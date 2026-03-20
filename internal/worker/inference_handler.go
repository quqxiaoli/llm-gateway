package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"llm-gateway/internal/domain"
	"llm-gateway/internal/infra/redis"
	"llm-gateway/internal/service"
	"llm-gateway/internal/tasks"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/hibiken/asynq"
)

type InferenceHandler struct {
	state   *redis.StateRepository
	pubsub  *redis.PubSubRepository
	apiKey  string
	model   string
	baseURL string
	router  *service.RouterService
}

func NewInferenceHandler(
	state *redis.StateRepository,
	pubsub *redis.PubSubRepository,
	apiKey string,
	model string,
	baseURL string,
	router *service.RouterService,
) *InferenceHandler {
	return &InferenceHandler{
		state:   state,
		pubsub:  pubsub,
		apiKey:  apiKey,
		model:   model,
		baseURL: baseURL,
		router:  router,
	}
}

// Handle 是任务的入口，Asynq 调用这个函数
// 返回 error 时 Asynq 会自动重试，重试次数由任务创建时配置
func (h *InferenceHandler) Handle(ctx context.Context, t *asynq.Task) error {
	var payload tasks.InferencePayload
	if err := json.Unmarshal(t.Payload(), &payload); err != nil {
		return fmt.Errorf("failed to unmarshal payload: %w", err)
	}

	h.router.IncrQueue()
	defer h.router.DecrQueue()

	h.state.RemoveFromStatusIndex(ctx, payload.RequestID, domain.StatusPending)
	h.state.AddToStatusIndex(ctx, payload.RequestID, domain.StatusDispatched)
	h.state.SetStatus(ctx, payload.RequestID, domain.StatusDispatched)

	if err := h.streamInference(ctx, payload); err != nil {
		log.Printf("inference failed for request %s: %v", payload.RequestID, err)
		h.state.RemoveFromStatusIndex(ctx, payload.RequestID, domain.StatusDispatched)
		h.state.SetStatus(ctx, payload.RequestID, domain.StatusFailed)
		return err
	}

	h.state.RemoveFromStatusIndex(ctx, payload.RequestID, domain.StatusDispatched)
	h.state.SetStatus(ctx, payload.RequestID, domain.StatusCompleted)
	return nil
}

// streamInference 调用 LLM API，把 token 流式推送到 Redis
func (h *InferenceHandler) streamInference(ctx context.Context, payload tasks.InferencePayload) error {
	// 构造请求体
	reqBody, err := json.Marshal(map[string]interface{}{
		"model":  h.model,
		"stream": true,
		"messages": []map[string]string{
			{"role": "user", "content": payload.Prompt},
		},
	})
	if err != nil {
		return err
	}

	// 发送 HTTP 请求到 LLM API
	req, err := http.NewRequestWithContext(ctx, "POST",
		h.baseURL+"/chat/completions",
		bytes.NewReader(reqBody),
	)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+h.apiKey)
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("LLM API returned status %d: %s", resp.StatusCode, string(body))
	}

	// 更新状态为 streaming
	h.state.SetStatus(ctx, payload.RequestID, domain.StatusStreaming)

	// 逐行读取 SSE 流（LLM API 流式输出格式是 Server-Sent Events）
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()

		// SSE 格式每行以 "data: " 开头
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		data := strings.TrimPrefix(line, "data: ")

		// "[DONE]" 表示流结束
		if data == "[DONE]" {
			break
		}

		// 解析 token
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			continue
		}
		if len(chunk.Choices) == 0 {
			continue
		}

		token := chunk.Choices[0].Delta.Content
		if token == "" {
			continue
		}

		// 1. 持久化到 Redis List，用于断线重连续传
		h.state.AppendToken(ctx, payload.RequestID, token)

		// 2. 实时推送到 Pub/Sub，用于当前连接的流式回传
		h.pubsub.PublishToken(ctx, payload.RequestID, token)
	}

	// 更新状态为 completed
	h.state.SetStatus(ctx, payload.RequestID, domain.StatusCompleted)
	return scanner.Err()
}

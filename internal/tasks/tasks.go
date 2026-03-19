package tasks

import (
	"encoding/json"
	"fmt"

	"github.com/hibiken/asynq"
)

// 任务类型常量，enqueue 和 worker 两边都用这个字符串匹配
const (
	TypeInference = "inference:run" // 执行推理任务
)

// 队列名称，按优先级分三个队列
// Asynq 会优先消费 critical，其次 default，最后 low
const (
	QueueCritical = "critical" // 高优先级：交互式实时请求
	QueueDefault  = "default"  // 普通请求
	QueueLow      = "low"      // 低优先级：批量处理请求
)

// InferencePayload 是推理任务的数据结构
// Worker 拿到这个 payload 后去调用 LLM API
type InferencePayload struct {
	RequestID string `json:"request_id"`
	UserID    uint   `json:"user_id"`
	Prompt    string `json:"prompt"`
	Model     string `json:"model"`
}

// NewInferenceTask 创建一个推理任务
// priority: 0=low, 1=default, 2=critical
func NewInferenceTask(payload InferencePayload, priority int) (*asynq.Task, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payload: %w", err)
	}

	queue := QueueDefault
	switch priority {
	case 2:
		queue = QueueCritical
	case 0:
		queue = QueueLow
	}

	return asynq.NewTask(TypeInference, data, asynq.Queue(queue)), nil
}

// NewInferenceTaskWithQueue 按指定队列名入队，用于负载路由场景
func NewInferenceTaskWithQueue(payload InferencePayload, queueName string) (*asynq.Task, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payload: %w", err)
	}
	return asynq.NewTask(TypeInference, data, asynq.Queue(queueName)), nil
}

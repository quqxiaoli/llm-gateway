package http

import (
	"llm-gateway/internal/domain"
	"llm-gateway/internal/infra/redis"
	"llm-gateway/internal/service"
	"llm-gateway/internal/tasks"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/hibiken/asynq"
)

type InferenceHandler struct {
	client  *asynq.Client
	state   *redis.StateRepository
	router  *service.RouterService
	monitor *service.MonitorService
}

func NewInferenceHandler(client *asynq.Client, state *redis.StateRepository, router *service.RouterService, monitor *service.MonitorService) *InferenceHandler {
	return &InferenceHandler{client: client, state: state, router: router, monitor: monitor}
}

// Submit 接收推理请求，扔进队列，立即返回 requestID
// 客户端拿到 requestID 后建立 WebSocket 连接等待结果
func (h *InferenceHandler) Submit(c *gin.Context) {
	if h.monitor.IsDegraded() {
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "service degraded, queue is full, please retry later",
		})
		return
	}
	var req struct {
		Prompt   string `json:"prompt" binding:"required"`
		Model    string `json:"model"`
		Priority int    `json:"priority"` // 0=low, 1=default, 2=critical
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// 从 JWT 中间件注入的 userID
	userID := c.GetUint("userID")

	// 生成唯一 requestID
	requestID := uuid.New().String()

	// 初始化状态为 pending
	if err := h.state.SetStatus(c.Request.Context(), requestID, domain.StatusPending); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to init request"})
		return
	}

	// 通过路由服务选择负载最小的节点队列
	queueName := h.router.Route(c.Request.Context(), req.Priority)

	payload := tasks.InferencePayload{
		RequestID: requestID,
		UserID:    userID,
		Prompt:    req.Prompt,
		Model:     req.Model,
	}
	// 持久化 payload 供宕机恢复
	if err := h.state.SavePayload(c.Request.Context(), requestID, payload); err != nil {
		log.Printf("failed to save payload: %v", err)
	}
	h.state.AddToStatusIndex(c.Request.Context(), requestID, domain.StatusPending)

	task, err := tasks.NewInferenceTaskWithQueue(payload, queueName)

	// 构造任务并入队
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create task"})
		return
	}

	if _, err := h.client.Enqueue(task); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to enqueue task"})
		return
	}

	// 立即返回 requestID，客户端用它建立 WebSocket 连接
	c.JSON(http.StatusAccepted, gin.H{
		"request_id": requestID,
		"status":     "pending",
		"queue":      queueName, // 返回实际使用的队列，便于调试
	})
}

// Status 查询推理请求的当前状态
func (h *InferenceHandler) Status(c *gin.Context) {
	requestID := c.Param("requestID")
	status, err := h.state.GetStatus(c.Request.Context(), requestID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "request not found"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"request_id": requestID,
		"status":     status,
	})
}

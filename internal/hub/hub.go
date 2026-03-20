package hub

import (
	"context"
	"llm-gateway/internal/infra/redis"
	"strings"
	"sync"

	"github.com/gorilla/websocket"
)

// Hub 维护 requestID → WebSocket 连接的映射表
// 当 Redis Pub/Sub 收到 token，Hub 根据 requestID 找到连接推送
type Hub struct {
	// clients 存储 requestID → WebSocket 连接
	// 用 sync.RWMutex 保证并发安全，多个 goroutine 同时读写这张表
	clients map[string]*websocket.Conn
	mu      sync.RWMutex
	pubsub  *redis.PubSubRepository
}

func NewHub(pubsub *redis.PubSubRepository) *Hub {
	return &Hub{
		clients: make(map[string]*websocket.Conn),
		pubsub:  pubsub,
	}
}

// Register 注册一个新的 WebSocket 连接
// 用户发起推理请求后，把 requestID 和连接绑定
func (h *Hub) Register(requestID string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[requestID] = conn
}

// Unregister 注销连接，推理完成或用户断线时调用
func (h *Hub) Unregister(requestID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, requestID)
}

// Send 向指定 requestID 的连接推送 token
func (h *Hub) Send(requestID string, token string) {
	h.mu.RLock()
	conn, ok := h.clients[requestID]
	h.mu.RUnlock()

	if !ok {
		// 连接不存在，用户可能已断线，token 已持久化在 Redis List 等待续读
		return
	}

	// 推送失败说明连接已断开，注销这个连接
	if err := conn.WriteMessage(websocket.TextMessage, []byte(token)); err != nil {
		h.Unregister(requestID)
	}
}

// StartGlobalSubscriber 启动全局订阅，Hub 级别共享一个 Redis 连接
// 用 PSubscribe 订阅 inference:stream:* 模式，避免每个 WS 连接单独订阅
func (h *Hub) StartGlobalSubscriber(ctx context.Context) {
	go func() {
		// PSubscribe 模式订阅，一个连接处理所有 requestID 的消息
		psub := h.pubsub.PSubscribe(ctx, "inference:stream:*")
		defer psub.Close()

		ch := psub.Channel()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				// channel 格式是 inference:stream:{requestID}，提取 requestID
				parts := strings.Split(msg.Channel, ":")
				if len(parts) < 3 {
					continue
				}
				requestID := parts[2]
				h.Send(requestID, msg.Payload)
			case <-ctx.Done():
				return
			}
		}
	}()
}

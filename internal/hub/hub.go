package hub

import (
	"context"
	"llm-gateway/internal/infra/redis"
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

// Subscribe 订阅某个请求的 token 流
// 每个 WebSocket 连接建立后，启动一个 goroutine 监听 Redis Pub/Sub
// 收到 token 后调用 Send 推给用户
func (h *Hub) Subscribe(ctx context.Context, requestID string) {
	sub := h.pubsub.Subscribe(ctx, requestID)
	defer sub.Close()

	ch := sub.Channel()
	for {
		select {
		case msg, ok := <-ch:
			if !ok {
				return
			}
			h.Send(requestID, msg.Payload)
		case <-ctx.Done():
			return
		}
	}
}

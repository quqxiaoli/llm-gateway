package hub

import (
	"context"
	"llm-gateway/internal/infra/redis"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	sendBufSize = 256              // 每个连接的发送缓冲区大小
	sendTimeout = 10 * time.Second // 写超时，超时则断开连接
)

// client 封装 WebSocket 连接和发送缓冲 channel
// 用 channel 实现背压：生产者写 channel，消费者从 channel 读后写 WebSocket
type client struct {
	conn   *websocket.Conn
	sendCh chan string // 带缓冲的发送队列
}

type Hub struct {
	clients map[string]*client
	mu      sync.RWMutex
	pubsub  *redis.PubSubRepository
}

func NewHub(pubsub *redis.PubSubRepository) *Hub {
	return &Hub{
		clients: make(map[string]*client),
		pubsub:  pubsub,
	}
}

func (h *Hub) Register(requestID string, conn *websocket.Conn) {
	c := &client{
		conn:   conn,
		sendCh: make(chan string, sendBufSize),
	}
	h.mu.Lock()
	h.clients[requestID] = c
	h.mu.Unlock()

	// 启动专属写 goroutine，从 sendCh 读 token 写入 WebSocket
	go h.writePump(requestID, c)
}

func (h *Hub) Unregister(requestID string) {
	h.mu.Lock()
	if c, ok := h.clients[requestID]; ok {
		close(c.sendCh) // 关闭 channel，writePump 会自动退出
		delete(h.clients, requestID)
	}
	h.mu.Unlock()
}

// Send 把 token 写入客户端的发送缓冲 channel
// 如果 channel 满了（背压触发），暂缓 100ms 后重试一次，仍满则断开连接
func (h *Hub) Send(requestID string, token string) {
	h.mu.RLock()
	c, ok := h.clients[requestID]
	h.mu.RUnlock()
	if !ok {
		return
	}

	select {
	case c.sendCh <- token:
		// 正常写入
	default:
		// channel 满，等待 100ms（背压控制）
		select {
		case c.sendCh <- token:
		case <-time.After(100 * time.Millisecond):
			// 仍然写不进去，客户端太慢，断开连接
			log.Printf("backpressure: dropping connection for request %s", requestID)
			h.Unregister(requestID)
		}
	}
}

// writePump 专属写 goroutine，串行写 WebSocket 保证顺序
func (h *Hub) writePump(requestID string, c *client) {
	defer func() {
		c.conn.Close()
	}()

	for token := range c.sendCh {
		c.conn.SetWriteDeadline(time.Now().Add(sendTimeout))
		if err := c.conn.WriteMessage(websocket.TextMessage, []byte(token)); err != nil {
			h.Unregister(requestID)
			return
		}
	}
}

// StartGlobalSubscriber 全局 PSubscribe，Hub 级别共享一个 Redis 订阅
func (h *Hub) StartGlobalSubscriber(ctx context.Context) {
	go func() {
		psub := h.pubsub.PSubscribe(ctx, "inference:stream:*")
		defer psub.Close()

		ch := psub.Channel()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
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

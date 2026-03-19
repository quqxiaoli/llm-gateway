package websocket

import (
	"context"
	"llm-gateway/internal/hub"
	"llm-gateway/internal/infra/redis"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const (
	// 心跳超时时间，超过这个时间没收到 pong 就断开连接
	pongWait = 60 * time.Second
	// 发送 ping 的间隔，必须小于 pongWait
	pingPeriod = 50 * time.Second
)

var upgrader = websocket.Upgrader{
	// 允许所有来源，生产环境应该校验 Origin
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Handler struct {
	hub   *hub.Hub
	state *redis.StateRepository
}

func NewHandler(hub *hub.Hub, state *redis.StateRepository) *Handler {
	return &Handler{hub: hub, state: state}
}

// Connect 处理 WebSocket 连接请求
// 路由：GET /ws/:requestID
func (h *Handler) Connect(c *gin.Context) {
	requestID := c.Param("requestID")

	// HTTP 升级为 WebSocket
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	defer func() {
		h.hub.Unregister(requestID)
		conn.Close()
	}()

	// 注册连接到 Hub
	h.hub.Register(requestID, conn)

	// 启动 goroutine 订阅 Redis Pub/Sub，收到 token 推给客户端
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.hub.Subscribe(ctx, requestID)

	// 断线重连：把 Redis List 里已有的 token 补发给客户端
	// offset 由客户端通过 query 参数传入，默认从 0 开始
	offset := int64(0)
	if tokens, err := h.state.GetTokensFrom(ctx, requestID, offset); err == nil {
		for _, token := range tokens {
			conn.WriteMessage(websocket.TextMessage, []byte(token))
		}
	}

	// 设置 pong 处理，收到客户端 pong 就刷新超时时间
	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// 启动心跳，定期发 ping
	go h.ping(conn)

	// 阻塞读，连接断开时退出
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

// ping 定期向客户端发送 ping
// 客户端没有在 pongWait 内回复 pong，ReadDeadline 超时，ReadMessage 返回错误，连接断开
func (h *Handler) ping(conn *websocket.Conn) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for range ticker.C {
		if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
			return
		}
	}
}

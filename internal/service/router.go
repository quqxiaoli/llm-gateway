package service

import (
	"context"
	"fmt"
	"llm-gateway/internal/domain"
	"llm-gateway/internal/infra/redis"
	"llm-gateway/internal/tasks"
	"os"
	"sync/atomic"
	"time"

	"github.com/hibiken/asynq"
)

type RouterService struct {
	registry    *redis.NodeRegistry
	asynqClient *asynq.Client
	nodeID      string
	queueSize   atomic.Int64 // 当前节点队列深度，原子操作保证并发安全
}

func NewRouterService(registry *redis.NodeRegistry, asynqClient *asynq.Client) *RouterService {
	// 用主机名作为节点唯一标识
	hostname, _ := os.Hostname()
	return &RouterService{
		registry:    registry,
		asynqClient: asynqClient,
		nodeID:      hostname,
	}
}

// StartHeartbeat 启动心跳，每10秒向 Redis 上报本节点状态
func (s *RouterService) StartHeartbeat(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		// 启动时立刻注册一次
		s.report(ctx)
		for {
			select {
			case <-ticker.C:
				s.report(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (s *RouterService) report(ctx context.Context) {
	s.registry.Register(ctx, domain.NodeStatus{
		NodeID:    s.nodeID,
		QueueSize: int(s.queueSize.Load()),
		Healthy:   true,
	})
}

// IncrQueue / DecrQueue 由 Worker 调用，维护本节点队列计数
func (s *RouterService) IncrQueue() { s.queueSize.Add(1) }
func (s *RouterService) DecrQueue() { s.queueSize.Add(-1) }

// Route 选择负载最小的节点，返回对应的 Asynq 队列名
// 如果没有健康节点，降级到默认队列
func (s *RouterService) Route(ctx context.Context, priority int) string {
	nodes, err := s.registry.ListHealthy(ctx)
	if err != nil || len(nodes) == 0 {
		// 降级：没有节点信息时走默认队列
		return tasks.QueueDefault
	}

	// 找队列深度最小的节点
	best := nodes[0]
	for _, n := range nodes[1:] {
		if n.QueueSize < best.QueueSize {
			best = n
		}
	}

	// 队列名按节点ID隔离，每个节点监听自己的队列
	return fmt.Sprintf("node:%s", best.NodeID)
}

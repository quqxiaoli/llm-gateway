package service

import (
	"context"
	"log"
	"time"

	"github.com/hibiken/asynq"
)

const (
	queueDepthThreshold = 100 // 队列深度超过此值触发降级
	monitorInterval     = 5 * time.Second
)

type MonitorService struct {
	inspector *asynq.Inspector
	degraded  bool // 当前是否处于降级状态
}

func NewMonitorService(inspector *asynq.Inspector) *MonitorService {
	return &MonitorService{inspector: inspector}
}

func (m *MonitorService) IsDegraded() bool {
	return m.degraded
}

// Start 定期检查队列深度，超阈值进入降级，恢复后退出降级
func (m *MonitorService) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(monitorInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				m.check()
			case <-ctx.Done():
				return
			}
		}
	}()
}

func (m *MonitorService) check() {
	queues := []string{"critical", "default", "low"}
	total := 0
	for _, q := range queues {
		info, err := m.inspector.GetQueueInfo(q)
		if err != nil {
			continue
		}
		total += info.Pending
	}

	if total > queueDepthThreshold && !m.degraded {
		m.degraded = true
		log.Printf("monitor: queue depth %d exceeded threshold, entering degraded mode", total)
	} else if total <= queueDepthThreshold && m.degraded {
		m.degraded = false
		log.Printf("monitor: queue depth %d recovered, exiting degraded mode", total)
	}
}

package worker

import (
	"llm-gateway/internal/config"
	"os"

	"github.com/hibiken/asynq"
)

// NewServer 创建 Asynq Worker 服务
// 三个队列的权重比是 6:3:1，critical 队列处理速度最快
// concurrency 控制同时处理多少个任务，避免打爆 LLM API
func NewServer(cfg *config.Config) *asynq.Server {
	hostname, _ := os.Hostname()
	nodeQueue := "node:" + hostname

	return asynq.NewServer(
		asynq.RedisClientOpt{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		},
		asynq.Config{
			Concurrency: cfg.Asynq.Concurrency,
			Queues: map[string]int{
				"critical": 6,
				"default":  3,
				"low":      1,
				nodeQueue:  5, // 监听本节点专属队列
			},
		},
	)
}

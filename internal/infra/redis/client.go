package redis

import (
	"context"
	"llm-gateway/internal/config"

	"github.com/redis/go-redis/v9"
)

// NewClient 创建一个新的 Redis 客户端并测试连接
// 所有的Redis操作都复用这一个client实例，避免频繁创建和销毁连接带来的性能问题
func NewClient(cfg *config.RedisConfig) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	if err := client.Ping(context.Background()).Err(); err != nil {
		return nil, err
	}
	return client, nil
}

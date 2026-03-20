package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"llm-gateway/internal/domain"

	"github.com/redis/go-redis/v9"
)

type PubSubRepository struct {
	client *redis.Client
}

func NewPubSubRepository(client *redis.Client) *PubSubRepository {
	return &PubSubRepository{client: client}
}

// PublishToken 将生成的 token 发布到 Redis 频道，供订阅者实时接收
// channel按requestID区分，确保每个请求的 token 都发送到对应的频道
// 同时AppendToken负责持久化，这里只负责实施推送
func (r *PubSubRepository) PublishToken(ctx context.Context, requestID string, token string) error {
	key := fmt.Sprintf("inference:stream:%s", requestID)
	return r.client.Publish(ctx, key, token).Err()
}

// Subscribe 订阅指定 requestID 的频道，接收实时 token 更新
// 用户的WebSocket所在实例调用这个，监听其他实例产生的token
func (r *PubSubRepository) Subscribe(ctx context.Context, requestID string) *redis.PubSub {
	key := fmt.Sprintf("inference:stream:%s", requestID)
	return r.client.Subscribe(ctx, key)
}

// PublishNodeStatus 发布节点状态更新，供监控系统或调度系统订阅
// 每个实例定期调用，让网关知道哪个节点有空余容量
func (r *PubSubRepository) PublishNodeStatus(ctx context.Context, status domain.NodeStatus) error {
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}
	return r.client.Publish(ctx, "nodes:status", string(data)).Err()
}

// 监听所有节点状态更新，供调度系统订阅，实时了解每个节点的负载情况
func (r *PubSubRepository) SubscribeNodeStatus(ctx context.Context) *redis.PubSub {
	return r.client.Subscribe(ctx, "nodes:status")
}

// PSubscribe 模式订阅，用于 Hub 全局共享订阅
// pattern 例如 "inference:stream:*"
func (r *PubSubRepository) PSubscribe(ctx context.Context, pattern string) *redis.PubSub {
	return r.client.PSubscribe(ctx, pattern)
}

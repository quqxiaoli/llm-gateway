package redis

import (
	"context"
	"fmt"
	"llm-gateway/internal/domain"
	"time"

	"github.com/redis/go-redis/v9"
)

type StateRepository struct {
	client *redis.Client
}

func NewStateRepository(client *redis.Client) *StateRepository {
	return &StateRepository{client: client}
}

// Set Status更新推理请求状态
// Key格式：inference:status:{requestID}
// 用redis而不是数据库，因为状态变化频繁
func (r *StateRepository) SetStatus(ctx context.Context, requestID string, status domain.InferenceStatus) error {
	key := fmt.Sprintf("inference:status:%s", requestID)
	return r.client.Set(ctx, key, string(status), 24*time.Hour).Err()
}

// Get Status获取推理请求状态
// 客户端可以轮询这个接口来获取最新状态，或者通过订阅状态变化的频道来实时获取更新
func (r *StateRepository) GetStatus(ctx context.Context, requestID string) (domain.InferenceStatus, error) {
	key := fmt.Sprintf("inference:status:%s", requestID)
	val, err := r.client.Get(ctx, key).Result()
	if err != nil {
		return "", err
	}
	return domain.InferenceStatus(val), nil
}

// AppendToken 把每个 token 按顺序追加到 Redis List
// 用 List 而不是 String，因为 List 支持按索引读取，断线重连后可以从 offset 续读
// key 格式：inference:tokens:{requestID}
func (r *StateRepository) AppendToken(ctx context.Context, requestID string, token string) error {
	key := fmt.Sprintf("inference:tokens:%s", requestID)
	return r.client.RPush(ctx, key, token).Err()
}

// GetTokensFrom 从指定 offset 开始读取 token，用于断线重连后的续传
// offset 是上次收到的最后一个 token 的索引
func (r *StateRepository) GetTokensFrom(ctx context.Context, requestID string, offset int64) ([]string, error) {
	key := fmt.Sprintf("inference:tokens:%s", requestID)
	return r.client.LRange(ctx, key, offset, -1).Result()
}

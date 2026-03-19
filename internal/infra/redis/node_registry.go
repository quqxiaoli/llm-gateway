package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"llm-gateway/internal/domain"

	"github.com/redis/go-redis/v9"
)

const (
	nodeKeyPrefix = "node:status:"
	nodeTTL       = 30 * time.Second // 节点超过30秒未上报则视为宕机
)

type NodeRegistry struct {
	client *redis.Client
}

func NewNodeRegistry(client *redis.Client) *NodeRegistry {
	return &NodeRegistry{client: client}
}

// Register 节点启动时注册自身，并定期调用以刷新 TTL
func (r *NodeRegistry) Register(ctx context.Context, status domain.NodeStatus) error {
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s%s", nodeKeyPrefix, status.NodeID)
	// TTL 到期自动删除，表示节点宕机
	return r.client.Set(ctx, key, data, nodeTTL).Err()
}

// ListHealthy 返回所有健康节点（TTL未过期）
func (r *NodeRegistry) ListHealthy(ctx context.Context) ([]domain.NodeStatus, error) {
	pattern := fmt.Sprintf("%s*", nodeKeyPrefix)
	keys, err := r.client.Keys(ctx, pattern).Result()
	if err != nil {
		return nil, err
	}

	var nodes []domain.NodeStatus
	for _, key := range keys {
		val, err := r.client.Get(ctx, key).Result()
		if err != nil {
			continue // TTL 刚过期，跳过
		}
		var node domain.NodeStatus
		if err := json.Unmarshal([]byte(val), &node); err != nil {
			continue
		}
		if node.Healthy {
			nodes = append(nodes, node)
		}
	}
	return nodes, nil
}

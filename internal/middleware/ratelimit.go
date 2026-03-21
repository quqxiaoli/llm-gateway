package middleware

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

// 令牌桶参数
const (
	bucketCapacity = 60 // 桶容量：最大突发请求数
	refillRate     = 1  // 每秒补充令牌数
)

// RateLimit 基于 Redis 的令牌桶限流
// 按用户、按模型两个维度独立限流
func RateLimit(client *redis.Client, maxRequests int) gin.HandlerFunc {
	return func(c *gin.Context) {
		userID, exists := c.Get("userID")
		if !exists {
			c.Next()
			return
		}

		// 按用户维度限流
		if !allowRequest(c.Request.Context(), client, fmt.Sprintf("rl:user:%v", userID)) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "rate limit exceeded",
			})
			return
		}

		c.Next()
	}
}

// RateLimitByModel 按模型维度限流，在推理接口单独使用
func RateLimitByModel(client *redis.Client, model string, maxRPS int) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := fmt.Sprintf("rl:model:%s", model)
		if !allowRequest(c.Request.Context(), client, key) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "model rate limit exceeded, try later",
			})
			return
		}
		c.Next()
	}
}

// allowRequest 令牌桶核心逻辑，用 Redis 原子操作实现
// 每个 key 对应一个桶，存储：当前令牌数 + 上次补充时间
func allowRequest(ctx context.Context, client *redis.Client, key string) bool {
	now := time.Now().Unix()
	tokensKey := key + ":tokens"
	tsKey := key + ":ts"

	// 用 pipeline 原子读取当前令牌数和上次补充时间
	pipe := client.Pipeline()
	tokensCmd := pipe.Get(ctx, tokensKey)
	tsCmd := pipe.Get(ctx, tsKey)
	pipe.Exec(ctx)

	tokens := float64(bucketCapacity)
	lastTS := now

	if t, err := strconv.ParseFloat(tokensCmd.Val(), 64); err == nil {
		tokens = t
	}
	if ts, err := strconv.ParseInt(tsCmd.Val(), 10, 64); err == nil {
		lastTS = ts
	}

	// 根据时间差补充令牌
	elapsed := float64(now - lastTS)
	tokens = tokens + elapsed*float64(refillRate)
	if tokens > bucketCapacity {
		tokens = bucketCapacity
	}

	// 消耗一个令牌
	if tokens < 1 {
		return false // 令牌不足，拒绝请求
	}
	tokens--

	// 原子写回
	pipe2 := client.Pipeline()
	pipe2.Set(ctx, tokensKey, tokens, 10*time.Minute)
	pipe2.Set(ctx, tsKey, now, 10*time.Minute)
	pipe2.Exec(ctx)

	return true
}

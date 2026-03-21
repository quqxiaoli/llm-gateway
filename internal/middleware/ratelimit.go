package middleware

import (
	"context"
	"fmt"
	"net/http"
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

var luaTokenBucket = redis.NewScript(`
local tokens_key = KEYS[1]
local ts_key = KEYS[2]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local tokens = tonumber(redis.call('GET', tokens_key)) or capacity
local last_ts = tonumber(redis.call('GET', ts_key)) or now

local elapsed = now - last_ts
tokens = math.min(capacity, tokens + elapsed * refill_rate)

if tokens < 1 then
    return 0
end

tokens = tokens - 1
redis.call('SET', tokens_key, tokens, 'EX', 600)
redis.call('SET', ts_key, now, 'EX', 600)
return 1
`)

func allowRequest(ctx context.Context, client *redis.Client, key string) bool {
	now := time.Now().Unix()
	result, err := luaTokenBucket.Run(ctx, client,
		[]string{key + ":tokens", key + ":ts"},
		bucketCapacity, refillRate, now,
	).Int()
	if err != nil {
		return true // Redis 异常时放行，避免限流误杀
	}
	return result == 1
}

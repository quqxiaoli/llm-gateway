package middleware

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

// RateLimit 基于 Redis 的令牌桶限流中间件
// 每个用户每分钟最多 maxRequests 个请求
func RateLimit(client *redis.Client, maxRequests int) gin.HandlerFunc {
	return func(c *gin.Context) {
		userID, exists := c.Get("userID")
		if !exists {
			c.Next()
			return
		}

		// key 按用户+分钟级别隔离，每分钟自动重置
		key := fmt.Sprintf("ratelimit:%v:%d", userID, time.Now().Unix()/60)

		// 原子自增计数
		count, err := client.Incr(context.Background(), key).Result()
		if err != nil {
			c.Next()
			return
		}

		// 第一次请求时设置过期时间，保证 key 自动清理
		if count == 1 {
			client.Expire(context.Background(), key, 2*time.Minute)
		}

		if count > int64(maxRequests) {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "rate limit exceeded",
			})
			return
		}

		c.Next()
	}
}

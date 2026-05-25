package middleware

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v9"
	"go.uber.org/zap"
)

// SlidingWindowRateLimiter implements per-IP rate limiting using Redis sorted sets.
// Algorithm: each request is recorded as a member (request_id) with score = unix_ms.
// On each request we atomically:
//  1. Remove members older than now-window (outside the window)
//  2. Count remaining members
//  3. Reject if count >= limit, otherwise add new member with TTL
//
// Lua script ensures atomicity — no TOCTOU race between check and add.
var slidingWindowScript = redis.NewScript(`
local key      = KEYS[1]
local now      = tonumber(ARGV[1])
local window   = tonumber(ARGV[2])
local limit    = tonumber(ARGV[3])
local req_id   = ARGV[4]
local cutoff   = now - window

redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
local count = redis.call('ZCARD', key)
if count >= limit then
  return 0
end
redis.call('ZADD', key, now, req_id)
redis.call('PEXPIRE', key, window)
return limit - count
`)

type RateLimiter struct {
	rdb           *redis.Client
	limit         int
	windowMS      int64
	logger        *zap.Logger
}

func NewRateLimiter(rdb *redis.Client, requests int, windowSeconds int, logger *zap.Logger) *RateLimiter {
	return &RateLimiter{
		rdb:      rdb,
		limit:    requests,
		windowMS: int64(windowSeconds) * 1000,
		logger:   logger,
	}
}

func (rl *RateLimiter) Handler() gin.HandlerFunc {
	return func(c *gin.Context) {
		ip := c.ClientIP()
		key := fmt.Sprintf("rl:sw:%s", ip)
		nowMS := time.Now().UnixMilli()
		reqID := fmt.Sprintf("%s:%d", ip, nowMS)

		remaining, err := slidingWindowScript.Run(
			context.Background(),
			rl.rdb,
			[]string{key},
			nowMS, rl.windowMS, rl.limit, reqID,
		).Int()

		if err != nil {
			// Fail open: log and allow request through rather than blocking everything
			rl.logger.Error("rate limiter redis error, failing open", zap.Error(err), zap.String("ip", ip))
			c.Next()
			return
		}

		c.Header("X-RateLimit-Limit", strconv.Itoa(rl.limit))
		c.Header("X-RateLimit-Remaining", strconv.Itoa(remaining))
		c.Header("X-RateLimit-Reset", strconv.FormatInt((nowMS+rl.windowMS)/1000, 10))

		if remaining == 0 {
			rl.logger.Warn("rate limit exceeded", zap.String("ip", ip))
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error":       "rate_limit_exceeded",
				"retry_after": rl.windowMS / 1000,
			})
			return
		}

		c.Next()
	}
}

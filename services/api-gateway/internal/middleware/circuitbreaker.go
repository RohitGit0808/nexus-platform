package middleware

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/sony/gobreaker"
	"go.uber.org/zap"
)

// CircuitBreakerMiddleware wraps each upstream with an independent circuit breaker.
// State machine: CLOSED → OPEN (on failure threshold) → HALF_OPEN (after timeout) → CLOSED
//
// Each upstream gets its own breaker so a failing payment service doesn't
// trip the inventory circuit breaker — bulkhead isolation.
type CircuitBreakerMiddleware struct {
	breakers map[string]*gobreaker.CircuitBreaker
	logger   *zap.Logger
}

func NewCircuitBreakerMiddleware(upstreams []string, timeout time.Duration, logger *zap.Logger) *CircuitBreakerMiddleware {
	breakers := make(map[string]*gobreaker.CircuitBreaker, len(upstreams))
	for _, name := range upstreams {
		n := name
		breakers[name] = gobreaker.NewCircuitBreaker(gobreaker.Settings{
			Name:        n,
			MaxRequests: 5,
			Interval:    60 * time.Second,
			Timeout:     timeout,
			ReadyToTrip: func(counts gobreaker.Counts) bool {
				// Trip when ≥60% of the last 10 requests failed
				total := counts.TotalRequests
				if total < 10 {
					return false
				}
				failureRatio := float64(counts.TotalFailures) / float64(total)
				return failureRatio >= 0.6
			},
			OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
				logger.Warn("circuit breaker state change",
					zap.String("service", name),
					zap.String("from", from.String()),
					zap.String("to", to.String()),
				)
			},
		})
	}
	return &CircuitBreakerMiddleware{breakers: breakers, logger: logger}
}

// Handler returns a Gin middleware that gates requests behind the named circuit breaker.
// The upstream name is set earlier in the routing layer via c.Set("upstream", name).
func (cb *CircuitBreakerMiddleware) Handler() gin.HandlerFunc {
	return func(c *gin.Context) {
		upstream, exists := c.Get("upstream")
		if !exists {
			c.Next()
			return
		}

		name, ok := upstream.(string)
		if !ok {
			c.Next()
			return
		}

		breaker, ok := cb.breakers[name]
		if !ok {
			c.Next()
			return
		}

		_, err := breaker.Execute(func() (interface{}, error) {
			c.Next()
			// Treat 5xx responses as circuit breaker failures
			if c.Writer.Status() >= http.StatusInternalServerError {
				return nil, gobreaker.ErrOpenState
			}
			return nil, nil
		})

		if err == gobreaker.ErrOpenState || err == gobreaker.ErrTooManyRequests {
			cb.logger.Warn("circuit breaker open, rejecting request",
				zap.String("service", name),
				zap.Error(err),
			)
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
				"error":   "service_unavailable",
				"service": name,
				"message": "upstream service is temporarily unavailable, please retry shortly",
			})
		}
	}
}

package proxy

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// UpstreamPool holds a set of upstream URLs for a service and round-robins across them.
type UpstreamPool struct {
	urls    []*url.URL
	counter atomic.Uint64
}

func NewUpstreamPool(rawURLs []string) (*UpstreamPool, error) {
	parsed := make([]*url.URL, 0, len(rawURLs))
	for _, raw := range rawURLs {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid upstream URL %q: %w", raw, err)
		}
		parsed = append(parsed, u)
	}
	return &UpstreamPool{urls: parsed}, nil
}

func (p *UpstreamPool) Next() *url.URL {
	idx := p.counter.Add(1) % uint64(len(p.urls))
	return p.urls[idx]
}

// ReverseProxyHandler creates a Gin handler that proxies to a named upstream pool.
// It:
//   - Round-robins across healthy upstream instances
//   - Injects X-Correlation-ID and X-Forwarded-For headers
//   - Strips the path prefix (e.g. /orders → /)
//   - Returns structured JSON errors on proxy failures
type ReverseProxyHandler struct {
	pools     map[string]*UpstreamPool
	transport http.RoundTripper
	logger    *zap.Logger
}

func NewReverseProxyHandler(
	pools map[string]*UpstreamPool,
	dialTimeout time.Duration,
	responseTimeout time.Duration,
	logger *zap.Logger,
) *ReverseProxyHandler {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   dialTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          200,
		MaxIdleConnsPerHost:   50,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: responseTimeout,
	}
	return &ReverseProxyHandler{
		pools:     pools,
		transport: transport,
		logger:    logger,
	}
}

// ProxyTo returns a Gin handler that proxies to the named upstream, stripping stripPrefix.
func (h *ReverseProxyHandler) ProxyTo(upstreamName string, stripPrefix string) gin.HandlerFunc {
	return func(c *gin.Context) {
		pool, ok := h.pools[upstreamName]
		if !ok {
			c.AbortWithStatusJSON(http.StatusBadGateway, gin.H{"error": "unknown upstream: " + upstreamName})
			return
		}

		// Tag the upstream so the circuit breaker middleware can identify it
		c.Set("upstream", upstreamName)

		target := pool.Next()
		proxy := &httputil.ReverseProxy{
			Director: func(req *http.Request) {
				req.URL.Scheme = target.Scheme
				req.URL.Host = target.Host
				req.Host = target.Host

				// Strip service-prefix routing segment
				if stripPrefix != "" {
					req.URL.Path = strings.TrimPrefix(req.URL.Path, stripPrefix)
					if req.URL.Path == "" {
						req.URL.Path = "/"
					}
				}

				// Propagate correlation ID
				if corrID := c.GetHeader("X-Correlation-ID"); corrID != "" {
					req.Header.Set("X-Correlation-ID", corrID)
				}

				req.Header.Set("X-Forwarded-For", c.ClientIP())
				req.Header.Set("X-Forwarded-Proto", "https")
			},
			ModifyResponse: func(resp *http.Response) error {
				resp.Header.Set("X-Served-By", "nexus-api-gateway")
				return nil
			},
			ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
				h.logger.Error("proxy error",
					zap.String("upstream", upstreamName),
					zap.String("path", req.URL.Path),
					zap.Error(err),
				)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadGateway)
				fmt.Fprintf(w, `{"error":"upstream_error","upstream":"%s"}`, upstreamName)
			},
			Transport: h.transport,
		}

		proxy.ServeHTTP(c.Writer, c.Request)
	}
}

package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nexus-platform/api-gateway/internal/config"
	"github.com/nexus-platform/api-gateway/internal/middleware"
	"github.com/nexus-platform/api-gateway/internal/proxy"
	"go.uber.org/zap"
)

// Server is the HTTP server for the API Gateway.
type Server struct {
	cfg    *config.Config
	log    *zap.Logger
	engine *gin.Engine
	http   *http.Server
}

// New builds a fully wired server with all middleware and routes.
func New(cfg *config.Config, log *zap.Logger) (*Server, error) {
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()

	// ── Middleware chain (order matters) ──────────────────────────────────────
	engine.Use(
		middleware.Recovery(log),           // panic → 500, log stack trace
		middleware.RequestID(),             // inject X-Request-ID + correlation ID
		middleware.Tracing("api-gateway"),  // OpenTelemetry span per request
		middleware.StructuredLogger(log),   // log every request with trace_id
		middleware.CORS(cfg.AllowedOrigins),
		middleware.Auth(cfg.JWTPublicKey),  // RS256 JWT validation
		middleware.RateLimit(cfg.RateLimit), // sliding window per IP
	)

	// ── Reverse proxy routes ──────────────────────────────────────────────────
	rp, err := proxy.NewReverseProxy(cfg, log)
	if err != nil {
		return nil, fmt.Errorf("build reverse proxy: %w", err)
	}

	// Health / readiness — bypass auth
	engine.GET("/health", healthHandler)
	engine.GET("/ready",  readyHandler)

	// Versioned API routes
	v1 := engine.Group("/v1")
	{
		v1.Any("/orders/*path",    rp.ForwardTo("order-service"))
		v1.Any("/inventory/*path", rp.ForwardTo("inventory-service"))
		v1.Any("/payments/*path",  rp.ForwardTo("payment-service"))
	}

	httpSrv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      engine,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	return &Server{cfg: cfg, log: log, engine: engine, http: httpSrv}, nil
}

// Start begins listening. Blocks until the context is cancelled.
func (s *Server) Start(ctx context.Context) error {
	s.log.Info("api-gateway starting", zap.Int("port", s.cfg.Port))

	errCh := make(chan error, 1)
	go func() {
		if err := s.http.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		s.log.Info("api-gateway shutting down gracefully...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return s.http.Shutdown(shutdownCtx)
	}
}

func healthHandler(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok", "service": "api-gateway"})
}

func readyHandler(c *gin.Context) {
	// In production: check Redis connectivity, downstream service reachability.
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

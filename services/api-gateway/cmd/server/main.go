package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v9"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nexus-platform/api-gateway/internal/config"
	"github.com/nexus-platform/api-gateway/internal/middleware"
	"github.com/nexus-platform/api-gateway/internal/proxy"
)

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	// ── OpenTelemetry tracer provider ────────────────────────────────────────
	tp, err := initTracer(cfg.Tracing.OTLPEndpoint, cfg.Tracing.ServiceName)
	if err != nil {
		logger.Error("failed to init tracer, tracing disabled", zap.Error(err))
	} else {
		otel.SetTracerProvider(tp)
		defer func() { _ = tp.Shutdown(context.Background()) }()
	}

	// ── Redis client ─────────────────────────────────────────────────────────
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		PoolSize:     50,
		MinIdleConns: 10,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		logger.Fatal("cannot connect to redis", zap.Error(err))
	}

	// ── Upstream proxy pools ─────────────────────────────────────────────────
	orderPool, _ := proxy.NewUpstreamPool([]string{cfg.Proxy.OrderServiceURL})
	inventoryPool, _ := proxy.NewUpstreamPool([]string{cfg.Proxy.InventoryServiceURL})
	paymentPool, _ := proxy.NewUpstreamPool([]string{cfg.Proxy.PaymentServiceURL})

	proxyHandler := proxy.NewReverseProxyHandler(
		map[string]*proxy.UpstreamPool{
			"order-service":     orderPool,
			"inventory-service": inventoryPool,
			"payment-service":   paymentPool,
		},
		cfg.Proxy.DialTimeout,
		cfg.Proxy.ResponseTimeout,
		logger,
	)

	// ── Middleware ───────────────────────────────────────────────────────────
	rateLimiter := middleware.NewRateLimiter(rdb, cfg.RateLimit.Requests, cfg.RateLimit.WindowSeconds, logger)
	cbMiddleware := middleware.NewCircuitBreakerMiddleware(
		[]string{"order-service", "inventory-service", "payment-service"},
		cfg.CircuitBreaker.Timeout,
		logger,
	)
	jwtAuth := middleware.NewJWTAuth(cfg.JWT.JWKSUrl, cfg.JWT.CacheTTL, logger)

	// ── Router ───────────────────────────────────────────────────────────────
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()

	r.Use(gin.Recovery())
	r.Use(correlationIDMiddleware())
	r.Use(otelgin.Middleware(cfg.Tracing.ServiceName))
	r.Use(rateLimiter.Handler())
	r.Use(cbMiddleware.Handler())

	// Health & metrics (no auth required)
	r.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/ready", func(c *gin.Context) {
		if err := rdb.Ping(c.Request.Context()).Err(); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready", "reason": "redis"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})

	// Authenticated routes
	auth := r.Group("/")
	auth.Use(jwtAuth.Handler())
	{
		auth.Any("/api/v1/orders/*path", proxyHandler.ProxyTo("order-service", "/api/v1/orders"))
		auth.Any("/api/v1/inventory/*path", proxyHandler.ProxyTo("inventory-service", "/api/v1/inventory"))
		auth.Any("/api/v1/payments/*path", proxyHandler.ProxyTo("payment-service", "/api/v1/payments"))
	}

	// ── Metrics server (separate port, not exposed externally) ───────────────
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsServer := &http.Server{
		Addr:    ":" + cfg.MetricsPort,
		Handler: metricsMux,
	}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server error", zap.Error(err))
		}
	}()

	// ── Main HTTP server with graceful shutdown ───────────────────────────────
	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		logger.Info("api-gateway listening", zap.String("port", cfg.Port))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("server error", zap.Error(err))
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down gracefully, waiting for in-flight requests...")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("forced shutdown", zap.Error(err))
	}
	logger.Info("server stopped")
}

func initTracer(endpoint, serviceName string) (*sdktrace.TracerProvider, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, err
	}

	exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithGRPCConn(conn))
	if err != nil {
		return nil, err
	}

	res, _ := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(serviceName)),
		resource.WithAttributes(semconv.ServiceVersion("1.0.0")),
	)

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.1))),
	)
	return tp, nil
}

func correlationIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		corrID := c.GetHeader("X-Correlation-ID")
		if corrID == "" {
			corrID = generateCorrelationID()
		}
		c.Request.Header.Set("X-Correlation-ID", corrID)
		c.Header("X-Correlation-ID", corrID)
		c.Next()
	}
}

func generateCorrelationID() string {
	return fmt.Sprintf("%d", time.Now().UnixNano())
}

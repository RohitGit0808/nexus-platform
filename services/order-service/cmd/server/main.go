package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/commands"
	"github.com/nexus-platform/order-service/internal/config"
	"github.com/nexus-platform/order-service/internal/eventstore"
	httphandler "github.com/nexus-platform/order-service/internal/http"
	"github.com/nexus-platform/order-service/internal/kafka"
	"github.com/nexus-platform/order-service/internal/queries"
	"github.com/nexus-platform/order-service/internal/repository"
	"github.com/nexus-platform/order-service/internal/saga"
)

func main() {
	cfg := config.Load()

	logger, _ := zap.NewProduction()
	defer logger.Sync()

	// ── OpenTelemetry ────────────────────────────────────────────────────────
	tp, err := initTracer(cfg.OTELEndpoint)
	if err != nil {
		logger.Fatal("failed to init tracer", zap.Error(err))
	}
	defer tp.Shutdown(context.Background())
	otel.SetTracerProvider(tp)

	// ── Database pool ────────────────────────────────────────────────────────
	pool, err := pgxpool.New(context.Background(), cfg.DatabaseURL)
	if err != nil {
		logger.Fatal("cannot connect to postgres", zap.Error(err))
	}
	defer pool.Close()

	// ── Kafka producer ───────────────────────────────────────────────────────
	producer, err := kafka.NewProducer(cfg.KafkaBrokers, logger)
	if err != nil {
		logger.Fatal("cannot create kafka producer", zap.Error(err))
	}
	defer producer.Close()

	// ── Dependency graph ─────────────────────────────────────────────────────
	eventStore := eventstore.NewPostgresEventStore(pool, logger)
	orderRepo := repository.NewOrderRepository(pool, eventStore, logger)
	sagaOrch := saga.NewOrderSagaOrchestrator(orderRepo, producer, cfg.InventoryServiceURL, cfg.PaymentServiceURL, logger)
	placeOrderHandler := commands.NewPlaceOrderHandler(orderRepo, sagaOrch, logger)
	cancelOrderHandler := commands.NewCancelOrderHandler(orderRepo, producer, logger)
	getOrderHandler := queries.NewGetOrderHandler(pool, logger)
	listOrdersHandler := queries.NewListOrdersHandler(pool, logger)

	handler := httphandler.NewHandler(placeOrderHandler, cancelOrderHandler, getOrderHandler, listOrdersHandler, logger)

	// ── HTTP server ──────────────────────────────────────────────────────────
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	handler.RegisterRoutes(router)

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("order-service listening", zap.Int("port", cfg.Port))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("server error", zap.Error(err))
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("graceful shutdown initiated")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("forced shutdown", zap.Error(err))
	}
	logger.Info("order-service stopped")
}

func initTracer(endpoint string) (*sdktrace.TracerProvider, error) {
	exporter, err := otlptracegrpc.New(
		context.Background(),
		otlptracegrpc.WithEndpoint(endpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName("order-service"),
			semconv.ServiceVersion("1.0.0"),
		)),
	)
	return tp, nil
}

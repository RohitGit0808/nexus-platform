module github.com/nexus-platform/inventory-service

go 1.22

require (
	github.com/gin-gonic/gin v1.10.0
	github.com/go-redis/redis/v9 v9.5.1
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.5.5
	github.com/prometheus/client_golang v1.19.0
	go.opentelemetry.io/otel v1.24.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.24.0
	go.opentelemetry.io/otel/sdk v1.24.0
	go.opentelemetry.io/otel/semconv/v1.21.0 v1.21.0
	go.uber.org/zap v1.27.0
)

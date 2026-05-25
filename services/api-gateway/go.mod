module github.com/nexus-platform/api-gateway

go 1.22

require (
	github.com/gin-gonic/gin v1.9.1
	github.com/go-redis/redis/v9 v9.5.1
	github.com/golang-jwt/jwt/v5 v5.2.1
	github.com/prometheus/client_golang v1.19.0
	github.com/sony/gobreaker v0.5.0
	github.com/spf13/viper v1.18.2
	go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin v0.49.0
	go.opentelemetry.io/otel v1.24.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.24.0
	go.opentelemetry.io/otel/sdk v1.24.0
	go.opentelemetry.io/otel/trace v1.24.0
	go.uber.org/zap v1.27.0
	google.golang.org/grpc v1.62.0
)

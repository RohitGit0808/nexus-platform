package config

import (
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Port        string
	MetricsPort string

	Redis RedisConfig
	JWT   JWTConfig
	Proxy ProxyConfig
	Tracing TracingConfig
	RateLimit RateLimitConfig
	CircuitBreaker CircuitBreakerConfig
}

type RedisConfig struct {
	Addr     string
	Password string
	DB       int
}

type JWTConfig struct {
	JWKSUrl        string
	CacheTTL       time.Duration
	AllowedIssuers []string
}

type ProxyConfig struct {
	OrderServiceURL     string
	InventoryServiceURL string
	PaymentServiceURL   string
	DialTimeout         time.Duration
	ResponseTimeout     time.Duration
}

type TracingConfig struct {
	OTLPEndpoint string
	ServiceName  string
}

type RateLimitConfig struct {
	Requests      int
	WindowSeconds int
}

type CircuitBreakerConfig struct {
	MaxRequests      uint32
	Interval         time.Duration
	Timeout          time.Duration
	FailureThreshold float64
}

func Load() (*Config, error) {
	viper.AutomaticEnv()

	viper.SetDefault("PORT", "8080")
	viper.SetDefault("METRICS_PORT", "9100")
	viper.SetDefault("REDIS_ADDR", "localhost:6379")
	viper.SetDefault("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317")
	viper.SetDefault("RATE_LIMIT_REQUESTS", 100)
	viper.SetDefault("RATE_LIMIT_WINDOW_SECONDS", 60)
	viper.SetDefault("JWT_JWKS_URL", "")

	return &Config{
		Port:        viper.GetString("PORT"),
		MetricsPort: viper.GetString("METRICS_PORT"),
		Redis: RedisConfig{
			Addr:     viper.GetString("REDIS_ADDR"),
			Password: viper.GetString("REDIS_PASSWORD"),
		},
		JWT: JWTConfig{
			JWKSUrl:  viper.GetString("JWT_JWKS_URL"),
			CacheTTL: 5 * time.Minute,
		},
		Proxy: ProxyConfig{
			OrderServiceURL:     viper.GetString("ORDER_SERVICE_URL"),
			InventoryServiceURL: viper.GetString("INVENTORY_SERVICE_URL"),
			PaymentServiceURL:   viper.GetString("PAYMENT_SERVICE_URL"),
			DialTimeout:         5 * time.Second,
			ResponseTimeout:     30 * time.Second,
		},
		Tracing: TracingConfig{
			OTLPEndpoint: viper.GetString("OTEL_EXPORTER_OTLP_ENDPOINT"),
			ServiceName:  "api-gateway",
		},
		RateLimit: RateLimitConfig{
			Requests:      viper.GetInt("RATE_LIMIT_REQUESTS"),
			WindowSeconds: viper.GetInt("RATE_LIMIT_WINDOW_SECONDS"),
		},
		CircuitBreaker: CircuitBreakerConfig{
			MaxRequests:      5,
			Interval:         60 * time.Second,
			Timeout:          30 * time.Second,
			FailureThreshold: 0.6,
		},
	}, nil
}

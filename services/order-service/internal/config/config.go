package config

import (
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Port                int
	DatabaseURL         string
	KafkaBrokers        []string
	InventoryServiceURL string
	PaymentServiceURL   string
	OTELEndpoint        string
}

func Load() *Config {
	return &Config{
		Port:                envInt("PORT", 8081),
		DatabaseURL:         envStr("DATABASE_URL", "postgres://nexus:nexus@localhost:5432/orders?sslmode=disable"),
		KafkaBrokers:        strings.Split(envStr("KAFKA_BROKERS", "localhost:9092"), ","),
		InventoryServiceURL: envStr("INVENTORY_SERVICE_URL", "http://localhost:8082"),
		PaymentServiceURL:   envStr("PAYMENT_SERVICE_URL", "http://localhost:8083"),
		OTELEndpoint:        envStr("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
	}
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

package config

import (
	"os"
	"strconv"
)

type Config struct {
	Port         int
	DatabaseURL  string
	RedisAddr    string
	OTELEndpoint string
}

func Load() *Config {
	return &Config{
		Port:         envInt("PORT", 8083),
		DatabaseURL:  envStr("DATABASE_URL", "postgres://nexus:nexus@localhost:5434/payments?sslmode=disable"),
		RedisAddr:    envStr("REDIS_ADDR", "localhost:6379"),
		OTELEndpoint: envStr("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
	}
}

func envStr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envInt(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		if n, _ := strconv.Atoi(v); n > 0 {
			return n
		}
	}
	return d
}

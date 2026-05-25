package config

import (
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Port          int
	DatabaseURL   string
	RedisAddrs    []string
	RedisPassword string
	OTELEndpoint  string
}

func Load() *Config {
	return &Config{
		Port:          envInt("PORT", 8082),
		DatabaseURL:   envStr("DATABASE_URL", "postgres://nexus:nexus@localhost:5433/inventory?sslmode=disable"),
		RedisAddrs:    strings.Split(envStr("REDIS_ADDRS", "localhost:7000,localhost:7001,localhost:7002"), ","),
		RedisPassword: envStr("REDIS_PASSWORD", ""),
		OTELEndpoint:  envStr("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),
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

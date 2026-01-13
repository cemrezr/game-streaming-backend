package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPPort        string
	GRPCPort        string
	ShutdownTimeout time.Duration
	MaxQueueSize    int
	WorkerTTL       time.Duration
}

func Load() (*Config, error) {
	maxQueueSize := 4096
	if envVal := os.Getenv("MAX_QUEUE_SIZE"); envVal != "" {
		if parsed, err := strconv.Atoi(envVal); err == nil && parsed > 0 {
			maxQueueSize = parsed
		}
	}

	return &Config{
		HTTPPort:        getEnv("HTTP_PORT", "8080"),
		GRPCPort:        getEnv("GRPC_PORT", "50051"),
		ShutdownTimeout: 30 * time.Second,
		MaxQueueSize:    maxQueueSize,
		WorkerTTL:       5 * time.Minute,
	}, nil
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

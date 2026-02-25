package app

import (
	"os"
	"strings"
)

type Config struct {
	GRPCPort            string
	HTTPPort            string
	KafkaBrokers        []string
	KafkaUploadTopic    string
	KafkaResultTopic    string
	ResultConsumerGroup string
	DocumentStorageDir  string
}

func LoadConfig() Config {
	return Config{
		GRPCPort:            envOrDefault("GRPC_PORT", "50051"),
		HTTPPort:            envOrDefault("HTTP_PORT", "8080"),
		KafkaBrokers:        splitAndTrim(envOrDefault("KAFKA_BROKERS", "localhost:19092")),
		KafkaUploadTopic:    envOrDefault("KAFKA_UPLOAD_TOPIC", "documents.uploaded"),
		KafkaResultTopic:    envOrDefault("KAFKA_RESULT_TOPIC", "extraction.completed"),
		ResultConsumerGroup: envOrDefault("KAFKA_RESULT_CONSUMER_GROUP", "grpc-service-result-updater"),
		DocumentStorageDir:  envOrDefault("DOCUMENT_STORAGE_DIR", "./data/documents"),
	}
}

func envOrDefault(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func splitAndTrim(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		clean := strings.TrimSpace(part)
		if clean != "" {
			out = append(out, clean)
		}
	}
	return out
}

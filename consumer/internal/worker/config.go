package worker

import (
	"os"
	"strconv"
	"strings"
)

type Config struct {
	KafkaBrokers       []string
	UploadTopic        string
	ResultTopic        string
	ConsumerGroupID    string
	NLPServiceURL      string
	NLPRequestTimeoutS int
}

func LoadConfig() Config {
	return Config{
		KafkaBrokers:       splitAndTrim(envOrDefault("KAFKA_BROKERS", "kafka:9092")),
		UploadTopic:        envOrDefault("KAFKA_UPLOAD_TOPIC", "documents.uploaded"),
		ResultTopic:        envOrDefault("KAFKA_RESULT_TOPIC", "extraction.completed"),
		ConsumerGroupID:    envOrDefault("KAFKA_CONSUMER_GROUP", "pdf-extraction-worker"),
		NLPServiceURL:      envOrDefault("NLP_SERVICE_URL", "http://nlp-service:8000/extract"),
		NLPRequestTimeoutS: envOrDefaultInt("NLP_REQUEST_TIMEOUT_S", 30),
	}
}

func envOrDefault(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func envOrDefaultInt(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	intValue, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return intValue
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

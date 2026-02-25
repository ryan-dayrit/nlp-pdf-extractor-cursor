package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/example/nlp-pdf-extractor/consumer/internal/worker"
)

func main() {
	logger := log.New(os.Stdout, "consumer: ", log.LstdFlags|log.Lmicroseconds)
	config := worker.LoadConfig()

	instance, err := worker.New(config, logger)
	if err != nil {
		logger.Fatalf("initialize worker: %v", err)
	}
	defer func() {
		if closeErr := instance.Close(); closeErr != nil {
			logger.Printf("close worker: %v", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Printf(
		"starting consumer brokers=%v upload_topic=%s result_topic=%s",
		config.KafkaBrokers,
		config.UploadTopic,
		config.ResultTopic,
	)
	if err := instance.Run(ctx); err != nil {
		logger.Fatalf("consumer run failed: %v", err)
	}
}

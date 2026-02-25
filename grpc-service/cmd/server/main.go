package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	extractorv1 "github.com/example/nlp-pdf-extractor/grpc-service/gen/extractor/v1"
	"github.com/example/nlp-pdf-extractor/grpc-service/internal/app"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

func main() {
	logger := log.New(os.Stdout, "grpc-service: ", log.LstdFlags|log.Lmicroseconds)
	config := app.LoadConfig()

	if len(config.KafkaBrokers) == 0 {
		logger.Fatal("kafka brokers are required")
	}

	if err := os.MkdirAll(config.DocumentStorageDir, 0o755); err != nil {
		logger.Fatalf("create document storage directory: %v", err)
	}

	store := app.NewStore()
	producer, err := app.NewKafkaProducer(config.KafkaBrokers, config.KafkaUploadTopic)
	if err != nil {
		logger.Fatalf("create Kafka producer: %v", err)
	}
	defer func() {
		if closeErr := producer.Close(); closeErr != nil {
			logger.Printf("close producer: %v", closeErr)
		}
	}()

	service := app.NewService(store, producer, config.DocumentStorageDir)

	resultConsumer, err := app.NewExtractionResultConsumer(
		config.KafkaBrokers,
		config.ResultConsumerGroup,
		config.KafkaResultTopic,
		store,
		logger,
	)
	if err != nil {
		logger.Fatalf("create extraction result consumer: %v", err)
	}
	defer func() {
		if closeErr := resultConsumer.Close(); closeErr != nil {
			logger.Printf("close result consumer: %v", closeErr)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	grpcServer := grpc.NewServer()
	extractorv1.RegisterExtractionServiceServer(grpcServer, service)

	grpcListener, err := net.Listen("tcp", ":"+config.GRPCPort)
	if err != nil {
		logger.Fatalf("listen grpc: %v", err)
	}

	httpServer := &http.Server{
		Addr:    ":" + config.HTTPPort,
		Handler: app.NewHTTPHandler(service, store),
	}

	group, groupCtx := errgroup.WithContext(ctx)

	group.Go(func() error {
		logger.Printf("starting extraction result consumer topic=%s", config.KafkaResultTopic)
		return resultConsumer.Run(groupCtx)
	})

	group.Go(func() error {
		logger.Printf("starting gRPC server on :%s", config.GRPCPort)
		go func() {
			<-groupCtx.Done()
			stopped := make(chan struct{})
			go func() {
				grpcServer.GracefulStop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-time.After(10 * time.Second):
				grpcServer.Stop()
			}
		}()
		err := grpcServer.Serve(grpcListener)
		if err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	})

	group.Go(func() error {
		logger.Printf("starting HTTP gateway on :%s", config.HTTPPort)
		go func() {
			<-groupCtx.Done()
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := httpServer.Shutdown(shutdownCtx); err != nil {
				logger.Printf("shutdown HTTP server: %v", err)
			}
		}()
		err := httpServer.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})

	if err := group.Wait(); err != nil {
		logger.Fatalf("service stopped with error: %v", err)
	}
	logger.Print("service stopped")
}

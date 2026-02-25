package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
)

type Worker struct {
	config        Config
	logger        *log.Logger
	nlpClient     *NLPClient
	producer      sarama.SyncProducer
	consumerGroup sarama.ConsumerGroup
}

func New(config Config, logger *log.Logger) (*Worker, error) {
	if len(config.KafkaBrokers) == 0 {
		return nil, fmt.Errorf("at least one Kafka broker is required")
	}

	producerConfig := sarama.NewConfig()
	producerConfig.Producer.RequiredAcks = sarama.WaitForAll
	producerConfig.Producer.Retry.Max = 5
	producerConfig.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer(config.KafkaBrokers, producerConfig)
	if err != nil {
		return nil, fmt.Errorf("create producer: %w", err)
	}

	consumerConfig := sarama.NewConfig()
	consumerConfig.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	consumerConfig.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumerGroup, err := sarama.NewConsumerGroup(config.KafkaBrokers, config.ConsumerGroupID, consumerConfig)
	if err != nil {
		_ = producer.Close()
		return nil, fmt.Errorf("create consumer group: %w", err)
	}

	return &Worker{
		config:        config,
		logger:        logger,
		nlpClient:     NewNLPClient(config.NLPServiceURL, time.Duration(config.NLPRequestTimeoutS)*time.Second),
		producer:      producer,
		consumerGroup: consumerGroup,
	}, nil
}

func (w *Worker) Close() error {
	var firstErr error
	if w.consumerGroup != nil {
		if err := w.consumerGroup.Close(); err != nil {
			firstErr = err
		}
	}
	if w.producer != nil {
		if err := w.producer.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (w *Worker) Run(ctx context.Context) error {
	handler := &consumerGroupHandler{worker: w}

	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := w.consumerGroup.Consume(ctx, []string{w.config.UploadTopic}, handler); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			w.logger.Printf("consume loop error: %v", err)
			time.Sleep(2 * time.Second)
		}
	}
}

func (w *Worker) processDocument(ctx context.Context, event DocumentUploadedEvent) ExtractionCompletedEvent {
	completed := ExtractionCompletedEvent{
		EventID:       uuid.NewString(),
		EventType:     EventExtractionCompleted,
		DocumentID:    event.DocumentID,
		ExtractedData: make(map[string]string),
		CompletedAt:   time.Now().UTC(),
	}

	extractedData, err := w.nlpClient.Extract(ctx, event.FilePath, event.DataPoints)
	if err != nil {
		completed.Error = err.Error()
		return completed
	}
	completed.ExtractedData = extractedData
	return completed
}

func (w *Worker) publishExtractionResult(event ExtractionCompletedEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal completion event: %w", err)
	}

	message := &sarama.ProducerMessage{
		Topic: w.config.ResultTopic,
		Key:   sarama.StringEncoder(event.DocumentID),
		Value: sarama.ByteEncoder(payload),
		Headers: []sarama.RecordHeader{
			{Key: []byte("event_type"), Value: []byte(EventExtractionCompleted)},
		},
		Timestamp: time.Now().UTC(),
	}

	_, _, err = w.producer.SendMessage(message)
	if err != nil {
		return fmt.Errorf("send completion event: %w", err)
	}
	return nil
}

type consumerGroupHandler struct {
	worker *Worker
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *consumerGroupHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for message := range claim.Messages() {
		var event DocumentUploadedEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			h.worker.logger.Printf("invalid upload event payload: %v", err)
			session.MarkMessage(message, "invalid payload")
			continue
		}

		h.worker.logger.Printf("processing document_id=%s file=%s", event.DocumentID, event.FileName)
		completedEvent := h.worker.processDocument(session.Context(), event)

		if err := h.worker.publishExtractionResult(completedEvent); err != nil {
			return err
		}

		session.MarkMessage(message, "processed")
	}
	return nil
}

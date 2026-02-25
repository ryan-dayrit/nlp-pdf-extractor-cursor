package app

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/IBM/sarama"
)

type KafkaProducer struct {
	producer sarama.SyncProducer
	topic    string
}

func NewKafkaProducer(brokers []string, topic string) (*KafkaProducer, error) {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5
	config.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, err
	}
	return &KafkaProducer{
		producer: producer,
		topic:    topic,
	}, nil
}

func (p *KafkaProducer) Close() error {
	if p == nil || p.producer == nil {
		return nil
	}
	return p.producer.Close()
}

func (p *KafkaProducer) PublishDocumentUploaded(ctx context.Context, event DocumentUploadedEvent) error {
	if p == nil || p.producer == nil {
		return errors.New("kafka producer is not initialized")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	message := &sarama.ProducerMessage{
		Topic: p.topic,
		Key:   sarama.StringEncoder(event.DocumentID),
		Value: sarama.ByteEncoder(payload),
		Headers: []sarama.RecordHeader{
			{Key: []byte("event_type"), Value: []byte(EventDocumentUploaded)},
		},
		Timestamp: time.Now().UTC(),
	}

	_, _, err = p.producer.SendMessage(message)
	return err
}

type ExtractionResultConsumer struct {
	group  sarama.ConsumerGroup
	topic  string
	store  *Store
	logger *log.Logger
}

func NewExtractionResultConsumer(
	brokers []string,
	groupID string,
	topic string,
	store *Store,
	logger *log.Logger,
) (*ExtractionResultConsumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, err
	}

	return &ExtractionResultConsumer{
		group:  group,
		topic:  topic,
		store:  store,
		logger: logger,
	}, nil
}

func (c *ExtractionResultConsumer) Close() error {
	if c == nil || c.group == nil {
		return nil
	}
	return c.group.Close()
}

func (c *ExtractionResultConsumer) Run(ctx context.Context) error {
	handler := &extractionResultHandler{
		store:  c.store,
		logger: c.logger,
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		err := c.group.Consume(ctx, []string{c.topic}, handler)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.logger.Printf("result-consumer: consume failed: %v", err)
			time.Sleep(2 * time.Second)
		}
	}
}

type extractionResultHandler struct {
	store  *Store
	logger *log.Logger
}

func (h *extractionResultHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *extractionResultHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *extractionResultHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for message := range claim.Messages() {
		var event ExtractionCompletedEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			h.logger.Printf("result-consumer: invalid event payload: %v", err)
			session.MarkMessage(message, "invalid payload")
			continue
		}

		if event.CompletedAt.IsZero() {
			event.CompletedAt = time.Now().UTC()
		}

		if event.Error != "" {
			h.store.MarkFailed(event.DocumentID, event.Error, event.CompletedAt)
		} else {
			h.store.MarkCompleted(event.DocumentID, event.ExtractedData, event.CompletedAt)
		}
		session.MarkMessage(message, "processed")
	}
	return nil
}

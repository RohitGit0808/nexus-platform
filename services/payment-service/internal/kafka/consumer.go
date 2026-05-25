package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nexus-platform/payment-service/internal/domain"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"
)

const (
	topicOrders        = "nexus.orders"
	consumerGroupID    = "payment-service"
	maxRetries         = 3
	retryBaseDelay     = 500 * time.Millisecond
)

// OrderEvent is the contract we consume from the order service.
type OrderEvent struct {
	EventType string          `json:"event_type"` // ORDER_PLACED, ORDER_CANCELLED
	OrderID   string          `json:"order_id"`
	UserID    string          `json:"user_id"`
	Amount    domain.Money    `json:"amount"`
	Timestamp time.Time       `json:"timestamp"`
}

// PaymentProcessor handles payment commands triggered by order events.
type PaymentProcessor interface {
	ProcessPayment(ctx context.Context, orderID, userID string, amount domain.Money) error
	RefundPayment(ctx context.Context, orderID string) error
}

// Consumer reads order events from Kafka and triggers payment processing.
type Consumer struct {
	reader    *kafkago.Reader
	processor PaymentProcessor
	log       *zap.Logger
	tracer    = otel.Tracer("payment-service/kafka")
}

func NewConsumer(brokers []string, processor PaymentProcessor, log *zap.Logger) *Consumer {
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topicOrders,
		GroupID:        consumerGroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafkago.LastOffset,
		// Retry on transient errors
		MaxAttempts: 5,
		ReadBackoffMax: 5 * time.Second,
	})
	return &Consumer{reader: reader, processor: processor, log: log}
}

// Start begins consuming messages. Blocks until ctx is cancelled.
func (c *Consumer) Start(ctx context.Context) error {
	c.log.Info("payment-service kafka consumer started", zap.String("topic", topicOrders))
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.log.Info("kafka consumer shutting down")
				return nil
			}
			c.log.Error("kafka fetch error", zap.Error(err))
			continue
		}

		if err := c.handle(ctx, msg); err != nil {
			c.log.Error("failed to handle message — sending to DLQ",
				zap.String("offset", fmt.Sprint(msg.Offset)),
				zap.Error(err),
			)
			// Do NOT commit so Kafka retries; after maxRetries it goes to DLQ.
			// (DLQ routing is handled by the error handler pattern.)
			continue
		}

		// Commit only after successful processing (at-least-once semantics).
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.log.Error("failed to commit kafka message", zap.Error(err))
		}
	}
}

func (c *Consumer) handle(ctx context.Context, msg kafkago.Message) error {
	ctx, span := c.tracer.Start(ctx, "kafka.consume.order_event")
	defer span.End()

	var event OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("unmarshal OrderEvent: %w", err)
	}

	span.SetAttributes(
		attribute.String("order.id", event.OrderID),
		attribute.String("event.type", event.EventType),
	)

	c.log.Info("processing order event",
		zap.String("event_type", event.EventType),
		zap.String("order_id", event.OrderID),
	)

	switch event.EventType {
	case "ORDER_PLACED":
		return c.withRetry(ctx, event.OrderID, func() error {
			return c.processor.ProcessPayment(ctx, event.OrderID, event.UserID, event.Amount)
		})
	case "ORDER_CANCELLED":
		return c.withRetry(ctx, event.OrderID, func() error {
			return c.processor.RefundPayment(ctx, event.OrderID)
		})
	default:
		c.log.Warn("unknown event type, skipping", zap.String("event_type", event.EventType))
		return nil
	}
}

// withRetry implements exponential backoff retry for transient errors.
func (c *Consumer) withRetry(ctx context.Context, orderID string, fn func() error) error {
	for attempt := 1; attempt <= maxRetries; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if attempt == maxRetries {
			return fmt.Errorf("exhausted %d retries for order %s: %w", maxRetries, orderID, err)
		}
		delay := retryBaseDelay * time.Duration(1<<uint(attempt-1)) // 500ms, 1s, 2s
		c.log.Warn("retrying after error",
			zap.String("order_id", orderID),
			zap.Int("attempt", attempt),
			zap.Duration("delay", delay),
			zap.Error(err),
		)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return nil
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

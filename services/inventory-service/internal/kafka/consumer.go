package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nexus-platform/inventory-service/internal/domain"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"
)

const (
	topicOrders     = "nexus.orders"
	consumerGroupID = "inventory-service"
)

// OrderEvent consumed from order service.
type OrderEvent struct {
	EventType  string              `json:"event_type"`
	OrderID    string              `json:"order_id"`
	Items      []domain.OrderItem  `json:"items"`
	Timestamp  time.Time           `json:"timestamp"`
}

// StockManager handles stock reservation and release operations.
type StockManager interface {
	ReserveStock(ctx context.Context, orderID string, items []domain.OrderItem) error
	ReleaseStock(ctx context.Context, orderID string) error
	ConfirmReservation(ctx context.Context, orderID string) error
}

// Consumer subscribes to order events and manages stock accordingly.
// This is the Saga participant for the inventory step.
type Consumer struct {
	reader  *kafkago.Reader
	manager StockManager
	log     *zap.Logger
	tracer  = otel.Tracer("inventory-service/kafka")
}

func NewConsumer(brokers []string, manager StockManager, log *zap.Logger) *Consumer {
	return &Consumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:        brokers,
			Topic:          topicOrders,
			GroupID:        consumerGroupID,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: time.Second,
		}),
		manager: manager,
		log:     log,
	}
}

func (c *Consumer) Start(ctx context.Context) error {
	c.log.Info("inventory-service kafka consumer started")
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.log.Error("kafka fetch error", zap.Error(err))
			continue
		}

		if processErr := c.handle(ctx, msg); processErr != nil {
			c.log.Error("inventory event handling failed",
				zap.Int64("offset", msg.Offset),
				zap.Error(processErr),
			)
			// Keep retrying — don't commit until processed or sent to DLQ.
			continue
		}

		_ = c.reader.CommitMessages(ctx, msg)
	}
}

func (c *Consumer) handle(ctx context.Context, msg kafkago.Message) error {
	ctx, span := c.tracer.Start(ctx, "kafka.inventory.handle")
	defer span.End()

	var event OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	span.SetAttributes(
		attribute.String("order.id", event.OrderID),
		attribute.String("event.type", event.EventType),
	)

	c.log.Info("handling inventory event",
		zap.String("type", event.EventType),
		zap.String("order_id", event.OrderID),
	)

	switch event.EventType {
	case "ORDER_PLACED":
		// Saga step: reserve stock. If this fails, the saga will compensate.
		return c.manager.ReserveStock(ctx, event.OrderID, event.Items)

	case "PAYMENT_CONFIRMED":
		// Stock reservation is now permanent — deduct from real inventory.
		return c.manager.ConfirmReservation(ctx, event.OrderID)

	case "ORDER_CANCELLED", "PAYMENT_FAILED":
		// Compensating transaction — release held stock back.
		return c.manager.ReleaseStock(ctx, event.OrderID)

	default:
		return nil // ignore unknown events
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/domain"
)

const (
	topicOrders = "nexus.orders"
)

// CloudEvent wraps domain events in CloudEvents v1.0 envelope format.
// Standardized event envelope enables schema evolution and multi-consumer contracts.
type CloudEvent struct {
	SpecVersion     string          `json:"specversion"`
	Type            string          `json:"type"`
	Source          string          `json:"source"`
	ID              string          `json:"id"`
	Time            time.Time       `json:"time"`
	DataContentType string          `json:"datacontenttype"`
	Data            json.RawMessage `json:"data"`
}

type Producer struct {
	writer *kafka.Writer
	logger *zap.Logger
}

func NewProducer(brokers []string, logger *zap.Logger) (*Producer, error) {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topicOrders,
		Balancer:     &kafka.Hash{}, // hash by order ID → same order always goes to same partition
		RequiredAcks: kafka.RequireAll,
		Compression:  kafka.Snappy,
		WriteTimeout: 10 * time.Second,
	}
	return &Producer{writer: w, logger: logger}, nil
}

// PublishOrderEvent serializes all uncommitted domain events and writes them
// to Kafka. Each domain event becomes one Kafka message; order ID is the key
// (guarantees ordering within a partition).
func (p *Producer) PublishOrderEvent(ctx context.Context, order *domain.Order) error {
	ctx, span := otel.Tracer("order-service").Start(ctx, "Producer.PublishOrderEvent")
	defer span.End()

	events := order.PopEvents()
	if len(events) == 0 {
		return nil
	}

	messages := make([]kafka.Message, 0, len(events))
	for _, e := range events {
		payload, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("marshaling event %s: %w", e.EventType(), err)
		}

		envelope := CloudEvent{
			SpecVersion:     "1.0",
			Type:            "com.nexus." + e.EventType(),
			Source:          "/services/order-service",
			ID:              order.ID,
			Time:            e.OccurredAt(),
			DataContentType: "application/json",
			Data:            payload,
		}
		envelopeBytes, err := json.Marshal(envelope)
		if err != nil {
			return fmt.Errorf("marshaling cloud event: %w", err)
		}

		// Inject trace context into Kafka headers for distributed tracing across services
		headers := injectTraceHeaders(ctx)

		messages = append(messages, kafka.Message{
			Key:     []byte(order.ID),
			Value:   envelopeBytes,
			Headers: headers,
		})
	}

	if err := p.writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("writing to kafka: %w", err)
	}

	p.logger.Info("published order events",
		zap.String("order_id", order.ID),
		zap.Int("event_count", len(messages)),
	)
	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

func injectTraceHeaders(ctx context.Context) []kafka.Header {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	headers := make([]kafka.Header, 0, len(carrier))
	for k, v := range carrier {
		headers = append(headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return headers
}

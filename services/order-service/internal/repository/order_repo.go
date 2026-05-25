package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/domain"
	"github.com/nexus-platform/order-service/internal/eventstore"
)

// OrderRepository is the interface for the write-side (command model) repository.
type OrderRepository interface {
	Save(ctx context.Context, order *domain.Order) error
	FindByID(ctx context.Context, id string) (*domain.Order, error)
}

type postgresOrderRepository struct {
	pool       *pgxpool.Pool
	eventStore eventstore.EventStore
	logger     *zap.Logger
}

func NewOrderRepository(pool *pgxpool.Pool, es eventstore.EventStore, logger *zap.Logger) OrderRepository {
	return &postgresOrderRepository{pool: pool, eventStore: es, logger: logger}
}

// Save persists uncommitted domain events and updates the orders snapshot table.
// Uses optimistic concurrency: fails if version in DB != order.Version-len(new events).
func (r *postgresOrderRepository) Save(ctx context.Context, order *domain.Order) error {
	ctx, span := otel.Tracer("order-service").Start(ctx, "OrderRepository.Save")
	defer span.End()
	span.SetAttributes(attribute.String("order.id", order.ID))

	events := order.PopEvents()
	if len(events) == 0 {
		return nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("beginning transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Persist events to event store
	if err := r.eventStore.AppendEvents(ctx, tx, order.ID, events, order.Version-len(events)); err != nil {
		return fmt.Errorf("appending events: %w", err)
	}

	// Update denormalized snapshot for fast reads
	itemsJSON, err := json.Marshal(order.Items)
	if err != nil {
		return fmt.Errorf("marshaling items: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO orders_snapshot (id, user_id, org_id, status, items, total_amount, payment_id, failure_reason, version, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (id) DO UPDATE SET
			status         = EXCLUDED.status,
			payment_id     = EXCLUDED.payment_id,
			failure_reason = EXCLUDED.failure_reason,
			version        = EXCLUDED.version,
			updated_at     = EXCLUDED.updated_at
		WHERE orders_snapshot.version < EXCLUDED.version`,
		order.ID, order.UserID, order.OrgID, string(order.Status),
		itemsJSON, order.TotalAmount.String(),
		order.PaymentID, order.FailureReason,
		order.Version, order.CreatedAt, order.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("upserting snapshot: %w", err)
	}

	return tx.Commit(ctx)
}

// FindByID reconstitutes an Order by replaying its event stream.
// For high-read aggregates with many events, the event store uses snapshots
// at every 50 events to bound replay time.
func (r *postgresOrderRepository) FindByID(ctx context.Context, id string) (*domain.Order, error) {
	ctx, span := otel.Tracer("order-service").Start(ctx, "OrderRepository.FindByID")
	defer span.End()
	span.SetAttributes(attribute.String("order.id", id))

	events, err := r.eventStore.LoadEvents(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("loading events for order %s: %w", id, err)
	}
	if len(events) == 0 {
		return nil, fmt.Errorf("order not found: %s", id)
	}

	order := &domain.Order{}
	for _, rawEvent := range events {
		de, err := deserializeDomainEvent(rawEvent)
		if err != nil {
			return nil, fmt.Errorf("deserializing event: %w", err)
		}
		order.ApplyEvent(de)
	}

	return order, nil
}

func deserializeDomainEvent(raw eventstore.RawEvent) (domain.DomainEvent, error) {
	switch raw.EventType {
	case "order.placed":
		var e domain.OrderPlacedEvent
		return e, json.Unmarshal(raw.Payload, &e)
	case "order.inventory_reserved":
		var e domain.InventoryReservedEvent
		return e, json.Unmarshal(raw.Payload, &e)
	case "order.payment_started":
		var e domain.PaymentStartedEvent
		return e, json.Unmarshal(raw.Payload, &e)
	case "order.confirmed":
		var e domain.OrderConfirmedEvent
		return e, json.Unmarshal(raw.Payload, &e)
	case "order.payment_failed":
		var e domain.PaymentFailedEvent
		return e, json.Unmarshal(raw.Payload, &e)
	case "order.inventory_released":
		var e domain.InventoryReleasedEvent
		return e, json.Unmarshal(raw.Payload, &e)
	case "order.cancelled":
		var e domain.OrderCancelledEvent
		return e, json.Unmarshal(raw.Payload, &e)
	default:
		return nil, fmt.Errorf("unknown event type: %s", raw.EventType)
	}
}

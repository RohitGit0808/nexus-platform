package domain

import (
	"time"

	"github.com/shopspring/decimal"
)

// DomainEvent is the base interface for all domain events in the Order context.
type DomainEvent interface {
	EventType() string
	AggregateID() string
	OccurredAt() time.Time
}

// ─── Concrete domain events ──────────────────────────────────────────────────

type OrderPlacedEvent struct {
	OrderID     string
	UserID      string
	OrgID       string
	Items       []OrderItem
	TotalAmount decimal.Decimal
	OccurredAt  time.Time
}

func (e OrderPlacedEvent) EventType() string      { return "order.placed" }
func (e OrderPlacedEvent) AggregateID() string    { return e.OrderID }
func (e OrderPlacedEvent) OccurredAt() time.Time  { return e.OccurredAt }

type InventoryReservedEvent struct {
	OrderID    string
	OccurredAt time.Time
}

func (e InventoryReservedEvent) EventType() string      { return "order.inventory_reserved" }
func (e InventoryReservedEvent) AggregateID() string    { return e.OrderID }
func (e InventoryReservedEvent) OccurredAt() time.Time  { return e.OccurredAt }

type PaymentStartedEvent struct {
	OrderID    string
	Amount     decimal.Decimal
	OccurredAt time.Time
}

func (e PaymentStartedEvent) EventType() string      { return "order.payment_started" }
func (e PaymentStartedEvent) AggregateID() string    { return e.OrderID }
func (e PaymentStartedEvent) OccurredAt() time.Time  { return e.OccurredAt }

type OrderConfirmedEvent struct {
	OrderID    string
	PaymentID  string
	OccurredAt time.Time
}

func (e OrderConfirmedEvent) EventType() string      { return "order.confirmed" }
func (e OrderConfirmedEvent) AggregateID() string    { return e.OrderID }
func (e OrderConfirmedEvent) OccurredAt() time.Time  { return e.OccurredAt }

type PaymentFailedEvent struct {
	OrderID    string
	Reason     string
	OccurredAt time.Time
}

func (e PaymentFailedEvent) EventType() string      { return "order.payment_failed" }
func (e PaymentFailedEvent) AggregateID() string    { return e.OrderID }
func (e PaymentFailedEvent) OccurredAt() time.Time  { return e.OccurredAt }

type InventoryReleasedEvent struct {
	OrderID    string
	OccurredAt time.Time
}

func (e InventoryReleasedEvent) EventType() string      { return "order.inventory_released" }
func (e InventoryReleasedEvent) AggregateID() string    { return e.OrderID }
func (e InventoryReleasedEvent) OccurredAt() time.Time  { return e.OccurredAt }

type OrderCancelledEvent struct {
	OrderID    string
	Reason     string
	PrevStatus string
	OccurredAt time.Time
}

func (e OrderCancelledEvent) EventType() string      { return "order.cancelled" }
func (e OrderCancelledEvent) AggregateID() string    { return e.OrderID }
func (e OrderCancelledEvent) OccurredAt() time.Time  { return e.OccurredAt }

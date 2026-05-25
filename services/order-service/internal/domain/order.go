package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// OrderStatus is the lifecycle state of an order.
type OrderStatus string

const (
	StatusPending            OrderStatus = "PENDING"
	StatusInventoryReserved  OrderStatus = "INVENTORY_RESERVED"
	StatusPaymentProcessing  OrderStatus = "PAYMENT_PROCESSING"
	StatusConfirmed          OrderStatus = "CONFIRMED"
	StatusPaymentFailed      OrderStatus = "PAYMENT_FAILED"
	StatusFailed             OrderStatus = "FAILED"
	StatusCancelled          OrderStatus = "CANCELLED"
)

// OrderItem is a line item within an order.
type OrderItem struct {
	ProductID   string          `json:"product_id"`
	SKU         string          `json:"sku"`
	Name        string          `json:"name"`
	Quantity    int             `json:"quantity"`
	UnitPrice   decimal.Decimal `json:"unit_price"`
	TotalPrice  decimal.Decimal `json:"total_price"`
}

// ShippingAddress is a value object with no identity.
type ShippingAddress struct {
	Line1      string `json:"line1"`
	Line2      string `json:"line2"`
	City       string `json:"city"`
	State      string `json:"state"`
	PostalCode string `json:"postal_code"`
	Country    string `json:"country"`
}

// Order is the aggregate root for the Order bounded context.
// All state mutations go through methods that emit domain events.
type Order struct {
	ID              string
	UserID          string
	OrgID           string
	Status          OrderStatus
	Items           []OrderItem
	ShippingAddress ShippingAddress
	TotalAmount     decimal.Decimal
	PaymentID       string
	FailureReason   string
	Version         int // optimistic concurrency version
	CreatedAt       time.Time
	UpdatedAt       time.Time

	// Uncommitted domain events — flushed by the event store after persistence
	events []DomainEvent
}

// NewOrder creates a new Order aggregate from a PlaceOrderCommand.
// Validates business invariants: at least one item, positive totals, valid address.
func NewOrder(userID, orgID string, items []OrderItem, addr ShippingAddress) (*Order, error) {
	if len(items) == 0 {
		return nil, fmt.Errorf("order must have at least one item")
	}

	var total decimal.Decimal
	for i, item := range items {
		if item.Quantity <= 0 {
			return nil, fmt.Errorf("item %s: quantity must be positive", item.ProductID)
		}
		if item.UnitPrice.IsNegative() {
			return nil, fmt.Errorf("item %s: unit price cannot be negative", item.ProductID)
		}
		items[i].TotalPrice = item.UnitPrice.Mul(decimal.NewFromInt(int64(item.Quantity)))
		total = total.Add(items[i].TotalPrice)
	}

	if addr.Country == "" || addr.PostalCode == "" {
		return nil, fmt.Errorf("shipping address requires country and postal code")
	}

	now := time.Now().UTC()
	o := &Order{
		ID:              uuid.New().String(),
		UserID:          userID,
		OrgID:           orgID,
		Status:          StatusPending,
		Items:           items,
		ShippingAddress: addr,
		TotalAmount:     total,
		Version:         1,
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	o.raise(OrderPlacedEvent{
		OrderID:     o.ID,
		UserID:      userID,
		OrgID:       orgID,
		Items:       items,
		TotalAmount: total,
		OccurredAt:  now,
	})

	return o, nil
}

// ReserveInventory transitions from PENDING to INVENTORY_RESERVED.
func (o *Order) ReserveInventory() error {
	if o.Status != StatusPending {
		return fmt.Errorf("cannot reserve inventory for order in status %s", o.Status)
	}
	o.Status = StatusInventoryReserved
	o.UpdatedAt = time.Now().UTC()
	o.raise(InventoryReservedEvent{OrderID: o.ID, OccurredAt: o.UpdatedAt})
	return nil
}

// StartPayment transitions from INVENTORY_RESERVED to PAYMENT_PROCESSING.
func (o *Order) StartPayment() error {
	if o.Status != StatusInventoryReserved {
		return fmt.Errorf("cannot start payment for order in status %s", o.Status)
	}
	o.Status = StatusPaymentProcessing
	o.UpdatedAt = time.Now().UTC()
	o.raise(PaymentStartedEvent{OrderID: o.ID, Amount: o.TotalAmount, OccurredAt: o.UpdatedAt})
	return nil
}

// Confirm transitions from PAYMENT_PROCESSING to CONFIRMED.
func (o *Order) Confirm(paymentID string) error {
	if o.Status != StatusPaymentProcessing {
		return fmt.Errorf("cannot confirm order in status %s", o.Status)
	}
	o.Status = StatusConfirmed
	o.PaymentID = paymentID
	o.UpdatedAt = time.Now().UTC()
	o.raise(OrderConfirmedEvent{OrderID: o.ID, PaymentID: paymentID, OccurredAt: o.UpdatedAt})
	return nil
}

// FailPayment records payment failure and triggers compensating transaction.
func (o *Order) FailPayment(reason string) error {
	if o.Status != StatusPaymentProcessing {
		return fmt.Errorf("cannot fail payment for order in status %s", o.Status)
	}
	o.Status = StatusPaymentFailed
	o.FailureReason = reason
	o.UpdatedAt = time.Now().UTC()
	o.raise(PaymentFailedEvent{OrderID: o.ID, Reason: reason, OccurredAt: o.UpdatedAt})
	return nil
}

// ReleaseInventory (compensating transaction) transitions PAYMENT_FAILED to FAILED.
func (o *Order) ReleaseInventory() error {
	if o.Status != StatusPaymentFailed {
		return fmt.Errorf("can only release inventory for PAYMENT_FAILED orders, got %s", o.Status)
	}
	o.Status = StatusFailed
	o.UpdatedAt = time.Now().UTC()
	o.raise(InventoryReleasedEvent{OrderID: o.ID, OccurredAt: o.UpdatedAt})
	return nil
}

// Cancel allows manual cancellation from PENDING or INVENTORY_RESERVED states.
func (o *Order) Cancel(reason string) error {
	if o.Status != StatusPending && o.Status != StatusInventoryReserved {
		return fmt.Errorf("cannot cancel order in status %s", o.Status)
	}
	prevStatus := o.Status
	o.Status = StatusCancelled
	o.FailureReason = reason
	o.UpdatedAt = time.Now().UTC()
	o.raise(OrderCancelledEvent{
		OrderID:    o.ID,
		Reason:     reason,
		PrevStatus: string(prevStatus),
		OccurredAt: o.UpdatedAt,
	})
	return nil
}

func (o *Order) raise(e DomainEvent) {
	o.Version++
	o.events = append(o.events, e)
}

// PopEvents returns all uncommitted events and clears the internal buffer.
func (o *Order) PopEvents() []DomainEvent {
	evts := o.events
	o.events = nil
	return evts
}

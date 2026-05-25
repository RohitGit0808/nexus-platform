package domain

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

type PaymentStatus string

const (
	PaymentPending   PaymentStatus = "PENDING"
	PaymentSuccess   PaymentStatus = "SUCCESS"
	PaymentFailed    PaymentStatus = "FAILED"
	PaymentRefunded  PaymentStatus = "REFUNDED"
)

var (
	ErrIdempotencyConflict = errors.New("idempotency key already used with different parameters")
	ErrPaymentNotFound     = errors.New("payment not found")
	ErrInvalidAmount       = errors.New("invalid payment amount")
)

// Payment is the aggregate for a single payment transaction.
// Idempotency is enforced at the repository level: same IdempotencyKey
// with same parameters returns the cached result; different parameters → error.
type Payment struct {
	ID             string
	OrderID        string
	UserID         string
	Amount         decimal.Decimal
	Currency       string
	Status         PaymentStatus
	FailureReason  string
	IdempotencyKey string
	ProcessedAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func NewPayment(orderID, userID, idempotencyKey, currency string, amount decimal.Decimal) (*Payment, error) {
	if amount.IsNegative() || amount.IsZero() {
		return nil, fmt.Errorf("%w: %s", ErrInvalidAmount, amount.String())
	}
	if currency == "" {
		return nil, errors.New("currency is required")
	}
	now := time.Now().UTC()
	return &Payment{
		ID:             uuid.NewString(),
		OrderID:        orderID,
		UserID:         userID,
		Amount:         amount,
		Currency:       currency,
		Status:         PaymentPending,
		IdempotencyKey: idempotencyKey,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}

func (p *Payment) MarkSuccess() {
	now := time.Now().UTC()
	p.Status = PaymentSuccess
	p.ProcessedAt = &now
	p.UpdatedAt = now
}

func (p *Payment) MarkFailed(reason string) {
	p.Status = PaymentFailed
	p.FailureReason = reason
	p.UpdatedAt = time.Now().UTC()
}

func (p *Payment) Refund() error {
	if p.Status != PaymentSuccess {
		return fmt.Errorf("can only refund successful payments, got %s", p.Status)
	}
	p.Status = PaymentRefunded
	p.UpdatedAt = time.Now().UTC()
	return nil
}

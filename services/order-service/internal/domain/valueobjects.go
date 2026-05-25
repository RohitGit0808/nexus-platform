package domain

import (
	"errors"
	"fmt"
	"strings"
)

// ─── Money ────────────────────────────────────────────────────────────────────
// Money is an immutable value object representing a monetary amount.
// Amount is stored in the smallest currency unit (cents for USD).

type Money struct {
	Amount   int64  `json:"amount"`    // e.g. 7990 = $79.90
	Currency string `json:"currency"`  // ISO 4217, e.g. "USD"
}

func NewMoney(amount int64, currency string) (Money, error) {
	currency = strings.ToUpper(strings.TrimSpace(currency))
	if len(currency) != 3 {
		return Money{}, fmt.Errorf("invalid currency code: %s", currency)
	}
	if amount < 0 {
		return Money{}, errors.New("money amount cannot be negative")
	}
	return Money{Amount: amount, Currency: currency}, nil
}

func (m Money) Add(other Money) (Money, error) {
	if m.Currency != other.Currency {
		return Money{}, fmt.Errorf("currency mismatch: %s vs %s", m.Currency, other.Currency)
	}
	return Money{Amount: m.Amount + other.Amount, Currency: m.Currency}, nil
}

func (m Money) IsZero() bool { return m.Amount == 0 }

func (m Money) String() string {
	return fmt.Sprintf("%s %.2f", m.Currency, float64(m.Amount)/100)
}

// ─── OrderID ──────────────────────────────────────────────────────────────────
// OrderID is a typed string to prevent accidental confusion with other IDs.

type OrderID string

func (id OrderID) String() string { return string(id) }
func (id OrderID) IsEmpty() bool  { return id == "" }

// ─── SKU ──────────────────────────────────────────────────────────────────────

type SKU string

func NewSKU(s string) (SKU, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	if s == "" {
		return "", errors.New("SKU cannot be empty")
	}
	return SKU(s), nil
}

// ─── OrderItem ────────────────────────────────────────────────────────────────

type OrderItem struct {
	SKU       SKU   `json:"sku"`
	Quantity  int   `json:"quantity"`
	UnitPrice Money `json:"unit_price"`
}

func (item OrderItem) Subtotal() (Money, error) {
	return NewMoney(item.UnitPrice.Amount*int64(item.Quantity), item.UnitPrice.Currency)
}

func (item OrderItem) Validate() error {
	if item.SKU.IsEmpty() { // zero value
		return errors.New("item SKU is required")
	}
	if item.Quantity <= 0 {
		return fmt.Errorf("item quantity must be > 0, got %d", item.Quantity)
	}
	if item.UnitPrice.IsZero() {
		return errors.New("item unit price cannot be zero")
	}
	return nil
}

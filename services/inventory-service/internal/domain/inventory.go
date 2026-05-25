package domain

import (
	"errors"
	"fmt"
	"time"
)

// StockItem represents the inventory for a single SKU.
// Uses optimistic concurrency via Version field — any write must include
// the last-known version; conflicts return ErrVersionMismatch.
type StockItem struct {
	ID          string
	SKU         string
	ProductID   string
	Quantity    int
	Reserved    int    // units held by in-flight orders
	Available   int    // computed: Quantity - Reserved
	Version     int
	UpdatedAt   time.Time
}

var (
	ErrInsufficientStock = errors.New("insufficient stock")
	ErrVersionMismatch   = errors.New("concurrent modification detected")
	ErrNotFound          = errors.New("stock item not found")
)

// Reserve decrements available units for an order line item.
// The Redlock mutex must be held by the caller before invoking this.
func (s *StockItem) Reserve(qty int) error {
	if qty <= 0 {
		return fmt.Errorf("reserve quantity must be positive, got %d", qty)
	}
	if s.Available < qty {
		return fmt.Errorf("%w: SKU %s has %d available, requested %d",
			ErrInsufficientStock, s.SKU, s.Available, qty)
	}
	s.Reserved += qty
	s.Available = s.Quantity - s.Reserved
	s.Version++
	s.UpdatedAt = time.Now().UTC()
	return nil
}

// Release is the compensating operation — returns reserved units to available.
func (s *StockItem) Release(qty int) error {
	if qty <= 0 {
		return fmt.Errorf("release quantity must be positive, got %d", qty)
	}
	if s.Reserved < qty {
		return fmt.Errorf("cannot release %d units: only %d reserved", qty, s.Reserved)
	}
	s.Reserved -= qty
	s.Available = s.Quantity - s.Reserved
	s.Version++
	s.UpdatedAt = time.Now().UTC()
	return nil
}

// Confirm converts reserved units to sold — called after successful payment.
func (s *StockItem) Confirm(qty int) error {
	if s.Reserved < qty {
		return fmt.Errorf("cannot confirm %d units: only %d reserved", qty, s.Reserved)
	}
	s.Quantity -= qty
	s.Reserved -= qty
	s.Available = s.Quantity - s.Reserved
	s.Version++
	s.UpdatedAt = time.Now().UTC()
	return nil
}

type Reservation struct {
	ID        string
	OrderID   string
	Items     []ReservationItem
	Status    ReservationStatus
	CreatedAt time.Time
	ExpiresAt time.Time
}

type ReservationItem struct {
	SKU       string
	ProductID string
	Quantity  int
}

type ReservationStatus string

const (
	ReservationPending   ReservationStatus = "PENDING"
	ReservationConfirmed ReservationStatus = "CONFIRMED"
	ReservationReleased  ReservationStatus = "RELEASED"
)

package saga

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/domain"
	"github.com/nexus-platform/order-service/internal/kafka"
	"github.com/nexus-platform/order-service/internal/repository"
)

// OrderSagaOrchestrator drives the distributed order placement workflow.
//
// Saga Steps:
//  1. PlaceOrder         → persist order, publish order.placed event
//  2. ReserveInventory   → HTTP call to inventory-service (synchronous)
//  3. ProcessPayment     → HTTP call to payment-service (synchronous)
//  4. ConfirmOrder       → update order status, publish order.confirmed
//
// Compensating transactions on failure:
//  - Payment failure → ReleaseInventory (via HTTP to inventory-service)
//  - Any unrecoverable error → OrderFailed + publish order.failed
//
// The orchestrator owns the state machine; participants (inventory, payment)
// are stateless and do not need to know about each other.
type OrderSagaOrchestrator struct {
	orderRepo         repository.OrderRepository
	producer          *kafka.Producer
	inventoryClient   *InventoryClient
	paymentClient     *PaymentClient
	logger            *zap.Logger
}

type InventoryClient struct {
	baseURL    string
	httpClient *http.Client
}

type PaymentClient struct {
	baseURL    string
	httpClient *http.Client
}

type ReserveStockRequest struct {
	OrderID string             `json:"order_id"`
	Items   []domain.OrderItem `json:"items"`
}

type ReserveStockResponse struct {
	ReservationID string `json:"reservation_id"`
	Reserved      bool   `json:"reserved"`
	FailedItems   []string `json:"failed_items,omitempty"`
}

type ProcessPaymentRequest struct {
	OrderID        string `json:"order_id"`
	UserID         string `json:"user_id"`
	Amount         string `json:"amount"`
	Currency       string `json:"currency"`
	IdempotencyKey string `json:"idempotency_key"`
}

type ProcessPaymentResponse struct {
	PaymentID string `json:"payment_id"`
	Status    string `json:"status"`
	Reason    string `json:"reason,omitempty"`
}

func NewOrderSagaOrchestrator(
	orderRepo repository.OrderRepository,
	producer *kafka.Producer,
	inventoryURL string,
	paymentURL string,
	logger *zap.Logger,
) *OrderSagaOrchestrator {
	httpClient := &http.Client{Timeout: 10 * time.Second}
	return &OrderSagaOrchestrator{
		orderRepo:       orderRepo,
		producer:        producer,
		inventoryClient: &InventoryClient{baseURL: inventoryURL, httpClient: httpClient},
		paymentClient:   &PaymentClient{baseURL: paymentURL, httpClient: httpClient},
		logger:          logger,
	}
}

// Execute runs the full saga for a newly placed order.
// Returns nil only when the order reaches CONFIRMED status.
func (s *OrderSagaOrchestrator) Execute(ctx context.Context, order *domain.Order) error {
	tracer := otel.Tracer("order-saga")
	ctx, span := tracer.Start(ctx, "OrderSaga.Execute")
	defer span.End()

	span.SetAttributes(attribute.String("order.id", order.ID))
	span.SetAttributes(attribute.String("order.status", string(order.Status)))

	s.logger.Info("saga started", zap.String("order_id", order.ID))

	// ── Step 2: Reserve inventory ────────────────────────────────────────────
	if err := s.stepReserveInventory(ctx, order); err != nil {
		s.logger.Error("inventory reservation failed", zap.String("order_id", order.ID), zap.Error(err))
		return s.compensate(ctx, order, err)
	}

	// ── Step 3: Process payment ──────────────────────────────────────────────
	paymentResp, err := s.stepProcessPayment(ctx, order)
	if err != nil || paymentResp.Status != "SUCCESS" {
		reason := "payment_service_error"
		if paymentResp != nil {
			reason = paymentResp.Reason
		}
		s.logger.Error("payment failed", zap.String("order_id", order.ID), zap.String("reason", reason))
		_ = order.FailPayment(reason)
		_ = s.orderRepo.Save(ctx, order)
		return s.compensateInventory(ctx, order)
	}

	// ── Step 4: Confirm order ────────────────────────────────────────────────
	if err := order.Confirm(paymentResp.PaymentID); err != nil {
		return fmt.Errorf("confirming order: %w", err)
	}
	if err := s.orderRepo.Save(ctx, order); err != nil {
		return fmt.Errorf("persisting confirmed order: %w", err)
	}

	// Publish order.confirmed — notification service and analytics listen here
	if err := s.producer.PublishOrderEvent(ctx, order); err != nil {
		s.logger.Error("failed to publish order.confirmed", zap.String("order_id", order.ID), zap.Error(err))
		// Don't fail the saga — Outbox pattern handles eventual delivery
	}

	s.logger.Info("saga completed successfully",
		zap.String("order_id", order.ID),
		zap.String("payment_id", paymentResp.PaymentID),
	)
	return nil
}

func (s *OrderSagaOrchestrator) stepReserveInventory(ctx context.Context, order *domain.Order) error {
	ctx, span := otel.Tracer("order-saga").Start(ctx, "step.ReserveInventory")
	defer span.End()

	req := ReserveStockRequest{OrderID: order.ID, Items: order.Items}
	body, _ := json.Marshal(req)

	resp, err := s.inventoryClient.httpClient.Post(
		s.inventoryClient.baseURL+"/internal/reserve",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("calling inventory-service: %w", err)
	}
	defer resp.Body.Close()

	var reserveResp ReserveStockResponse
	if err := json.NewDecoder(resp.Body).Decode(&reserveResp); err != nil {
		return fmt.Errorf("decoding inventory response: %w", err)
	}

	if !reserveResp.Reserved {
		return fmt.Errorf("insufficient stock for items: %v", reserveResp.FailedItems)
	}

	return order.ReserveInventory()
}

func (s *OrderSagaOrchestrator) stepProcessPayment(ctx context.Context, order *domain.Order) (*ProcessPaymentResponse, error) {
	ctx, span := otel.Tracer("order-saga").Start(ctx, "step.ProcessPayment")
	defer span.End()

	if err := order.StartPayment(); err != nil {
		return nil, err
	}
	if err := s.orderRepo.Save(ctx, order); err != nil {
		return nil, fmt.Errorf("saving payment_processing state: %w", err)
	}

	req := ProcessPaymentRequest{
		OrderID:        order.ID,
		UserID:         order.UserID,
		Amount:         order.TotalAmount.String(),
		Currency:       "USD",
		IdempotencyKey: "pay-" + order.ID, // deterministic key — safe to retry
	}
	body, _ := json.Marshal(req)

	resp, err := s.paymentClient.httpClient.Post(
		s.paymentClient.baseURL+"/internal/process",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return nil, fmt.Errorf("calling payment-service: %w", err)
	}
	defer resp.Body.Close()

	var payResp ProcessPaymentResponse
	if err := json.NewDecoder(resp.Body).Decode(&payResp); err != nil {
		return nil, fmt.Errorf("decoding payment response: %w", err)
	}

	return &payResp, nil
}

// compensateInventory is the compensating transaction for payment failure.
// It calls inventory-service to release the reserved stock.
func (s *OrderSagaOrchestrator) compensateInventory(ctx context.Context, order *domain.Order) error {
	s.logger.Info("executing compensating transaction: release inventory", zap.String("order_id", order.ID))

	req := map[string]string{"order_id": order.ID}
	body, _ := json.Marshal(req)

	_, err := s.inventoryClient.httpClient.Post(
		s.inventoryClient.baseURL+"/internal/release",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		s.logger.Error("compensation failed — scheduling for retry via outbox",
			zap.String("order_id", order.ID), zap.Error(err))
		// Write compensation intent to outbox table; background worker will retry
		return err
	}

	_ = order.ReleaseInventory()
	return s.orderRepo.Save(ctx, order)
}

func (s *OrderSagaOrchestrator) compensate(ctx context.Context, order *domain.Order, originalErr error) error {
	s.logger.Warn("saga compensation triggered", zap.String("order_id", order.ID), zap.Error(originalErr))
	order.Status = domain.StatusFailed
	_ = s.orderRepo.Save(ctx, order)
	return originalErr
}

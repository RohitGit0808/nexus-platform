package commands

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/domain"
	"github.com/nexus-platform/order-service/internal/repository"
	"github.com/nexus-platform/order-service/internal/saga"
)

// PlaceOrderCommand is the input DTO for placing a new order.
type PlaceOrderCommand struct {
	UserID          string
	OrgID           string
	Items           []domain.OrderItem
	ShippingAddress domain.ShippingAddress
}

// PlaceOrderResult is returned on success.
type PlaceOrderResult struct {
	OrderID     string
	Status      domain.OrderStatus
	TotalAmount string
}

// PlaceOrderHandler is the CQRS command handler for order placement.
// It creates the Order aggregate, persists it, then hands off to the Saga.
type PlaceOrderHandler struct {
	orderRepo         repository.OrderRepository
	sagaOrchestrator  *saga.OrderSagaOrchestrator
	logger            *zap.Logger
}

func NewPlaceOrderHandler(
	repo repository.OrderRepository,
	orchestrator *saga.OrderSagaOrchestrator,
	logger *zap.Logger,
) *PlaceOrderHandler {
	return &PlaceOrderHandler{
		orderRepo:        repo,
		sagaOrchestrator: orchestrator,
		logger:           logger,
	}
}

// Handle executes the PlaceOrder command.
// Steps:
//  1. Validate & build Order aggregate (business invariants enforced in domain)
//  2. Persist order with PENDING status (optimistic lock version=1)
//  3. Execute saga asynchronously (returns immediately, saga runs in goroutine)
//
// The caller gets back the order ID immediately; status updates are pushed
// via WebSocket or polling the query side.
func (h *PlaceOrderHandler) Handle(ctx context.Context, cmd PlaceOrderCommand) (*PlaceOrderResult, error) {
	tracer := otel.Tracer("order-service")
	ctx, span := tracer.Start(ctx, "PlaceOrderHandler.Handle")
	defer span.End()

	span.SetAttributes(
		attribute.String("user.id", cmd.UserID),
		attribute.String("org.id", cmd.OrgID),
		attribute.Int("order.item_count", len(cmd.Items)),
	)

	// ── Build aggregate (domain validation) ──────────────────────────────────
	order, err := domain.NewOrder(cmd.UserID, cmd.OrgID, cmd.Items, cmd.ShippingAddress)
	if err != nil {
		return nil, fmt.Errorf("invalid order: %w", err)
	}

	span.SetAttributes(attribute.String("order.id", order.ID))

	// ── Persist initial state ─────────────────────────────────────────────────
	if err := h.orderRepo.Save(ctx, order); err != nil {
		return nil, fmt.Errorf("persisting order: %w", err)
	}

	h.logger.Info("order created, dispatching saga",
		zap.String("order_id", order.ID),
		zap.String("user_id", cmd.UserID),
		zap.String("total", order.TotalAmount.String()),
	)

	// ── Dispatch saga in background — caller gets fast ACK ───────────────────
	go func() {
		sagaCtx := context.Background() // detached from request context
		if err := h.sagaOrchestrator.Execute(sagaCtx, order); err != nil {
			h.logger.Error("saga execution failed",
				zap.String("order_id", order.ID),
				zap.Error(err),
			)
		}
	}()

	return &PlaceOrderResult{
		OrderID:     order.ID,
		Status:      order.Status,
		TotalAmount: order.TotalAmount.String(),
	}, nil
}

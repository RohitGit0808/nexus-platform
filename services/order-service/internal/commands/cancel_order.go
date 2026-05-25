package commands

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/kafka"
	"github.com/nexus-platform/order-service/internal/repository"
)

type CancelOrderCommand struct {
	OrderID string
	UserID  string
	Reason  string
}

type CancelOrderHandler struct {
	repo     repository.OrderRepository
	producer *kafka.Producer
	logger   *zap.Logger
}

func NewCancelOrderHandler(repo repository.OrderRepository, producer *kafka.Producer, logger *zap.Logger) *CancelOrderHandler {
	return &CancelOrderHandler{repo: repo, producer: producer, logger: logger}
}

func (h *CancelOrderHandler) Handle(ctx context.Context, cmd CancelOrderCommand) error {
	ctx, span := otel.Tracer("order-service").Start(ctx, "CancelOrderHandler.Handle")
	defer span.End()
	span.SetAttributes(attribute.String("order.id", cmd.OrderID))

	order, err := h.repo.FindByID(ctx, cmd.OrderID)
	if err != nil {
		return fmt.Errorf("finding order: %w", err)
	}

	// Authorization check: only the owning user can cancel
	if order.UserID != cmd.UserID {
		return fmt.Errorf("unauthorized: order %s does not belong to user %s", cmd.OrderID, cmd.UserID)
	}

	if err := order.Cancel(cmd.Reason); err != nil {
		return fmt.Errorf("cancelling order: %w", err)
	}

	if err := h.repo.Save(ctx, order); err != nil {
		return fmt.Errorf("saving cancelled order: %w", err)
	}

	if err := h.producer.PublishOrderEvent(ctx, order); err != nil {
		h.logger.Error("failed to publish cancellation event",
			zap.String("order_id", cmd.OrderID),
			zap.Error(err),
		)
	}

	h.logger.Info("order cancelled",
		zap.String("order_id", cmd.OrderID),
		zap.String("reason", cmd.Reason),
	)
	return nil
}

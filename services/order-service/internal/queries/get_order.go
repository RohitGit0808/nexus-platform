package queries

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/shopspring/decimal"
)

// OrderReadModel is the CQRS read model — denormalized for fast queries.
// Built from domain events; diverges from the write model intentionally.
type OrderReadModel struct {
	ID          string          `json:"id"`
	UserID      string          `json:"user_id"`
	Status      string          `json:"status"`
	Items       []OrderItemView `json:"items"`
	TotalAmount decimal.Decimal `json:"total_amount"`
	PaymentID   string          `json:"payment_id,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type OrderItemView struct {
	ProductID  string          `json:"product_id"`
	SKU        string          `json:"sku"`
	Name       string          `json:"name"`
	Quantity   int             `json:"quantity"`
	UnitPrice  decimal.Decimal `json:"unit_price"`
	TotalPrice decimal.Decimal `json:"total_price"`
}

type GetOrderHandler struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func NewGetOrderHandler(pool *pgxpool.Pool, logger *zap.Logger) *GetOrderHandler {
	return &GetOrderHandler{pool: pool, logger: logger}
}

// Handle queries the read-side (materialized view) — never touches the event store.
func (h *GetOrderHandler) Handle(ctx context.Context, orderID, userID string) (*OrderReadModel, error) {
	ctx, span := otel.Tracer("order-service").Start(ctx, "GetOrderHandler.Handle")
	defer span.End()
	span.SetAttributes(attribute.String("order.id", orderID))

	const q = `
		SELECT o.id, o.user_id, o.status, o.total_amount, o.payment_id, o.created_at, o.updated_at
		FROM orders_view o
		WHERE o.id = $1 AND o.user_id = $2`

	row := h.pool.QueryRow(ctx, q, orderID, userID)

	var rm OrderReadModel
	var totalStr string
	err := row.Scan(
		&rm.ID, &rm.UserID, &rm.Status, &totalStr,
		&rm.PaymentID, &rm.CreatedAt, &rm.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("querying order %s: %w", orderID, err)
	}

	rm.TotalAmount, err = decimal.NewFromString(totalStr)
	if err != nil {
		return nil, fmt.Errorf("parsing total amount: %w", err)
	}

	items, err := h.queryItems(ctx, orderID)
	if err != nil {
		return nil, err
	}
	rm.Items = items

	return &rm, nil
}

func (h *GetOrderHandler) queryItems(ctx context.Context, orderID string) ([]OrderItemView, error) {
	const q = `
		SELECT product_id, sku, name, quantity, unit_price, total_price
		FROM order_items_view
		WHERE order_id = $1
		ORDER BY created_at`

	rows, err := h.pool.Query(ctx, q, orderID)
	if err != nil {
		return nil, fmt.Errorf("querying order items: %w", err)
	}
	defer rows.Close()

	var items []OrderItemView
	for rows.Next() {
		var item OrderItemView
		var unitStr, totalStr string
		if err := rows.Scan(&item.ProductID, &item.SKU, &item.Name, &item.Quantity, &unitStr, &totalStr); err != nil {
			return nil, err
		}
		item.UnitPrice, _ = decimal.NewFromString(unitStr)
		item.TotalPrice, _ = decimal.NewFromString(totalStr)
		items = append(items, item)
	}
	return items, rows.Err()
}

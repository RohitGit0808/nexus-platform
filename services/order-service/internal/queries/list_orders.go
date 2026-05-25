package queries

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"
)

type ListOrdersQuery struct {
	UserID    string
	Status    string
	PageSize  int
	PageToken string // cursor-based pagination (order ID)
}

type ListOrdersResult struct {
	Orders        []OrderSummary `json:"orders"`
	NextPageToken string         `json:"next_page_token,omitempty"`
	TotalCount    int            `json:"total_count"`
}

type OrderSummary struct {
	ID          string    `json:"id"`
	Status      string    `json:"status"`
	TotalAmount string    `json:"total_amount"`
	ItemCount   int       `json:"item_count"`
	CreatedAt   time.Time `json:"created_at"`
}

type ListOrdersHandler struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func NewListOrdersHandler(pool *pgxpool.Pool, logger *zap.Logger) *ListOrdersHandler {
	return &ListOrdersHandler{pool: pool, logger: logger}
}

// Handle returns a cursor-paginated list of orders for a user.
// Uses keyset pagination (cursor on order ID) for O(1) performance at any offset.
func (h *ListOrdersHandler) Handle(ctx context.Context, q ListOrdersQuery) (*ListOrdersResult, error) {
	ctx, span := otel.Tracer("order-service").Start(ctx, "ListOrdersHandler.Handle")
	defer span.End()

	if q.PageSize <= 0 || q.PageSize > 100 {
		q.PageSize = 20
	}

	// Keyset pagination: fetch one extra to detect if there's a next page
	fetchSize := q.PageSize + 1

	var (
		rows interface{ Scan(...any) error }
		err  error
	)

	if q.PageToken == "" {
		query := `
			SELECT id, status, total_amount, item_count, created_at
			FROM orders_summary_view
			WHERE user_id = $1 AND ($2 = '' OR status = $2)
			ORDER BY created_at DESC, id DESC
			LIMIT $3`
		rows2, e := h.pool.Query(ctx, query, q.UserID, q.Status, fetchSize)
		if e != nil {
			return nil, fmt.Errorf("listing orders: %w", e)
		}
		_ = rows2
		rows = nil
		// simplified: just return the rows2 inline
		var summaries []OrderSummary
		for rows2.Next() {
			var s OrderSummary
			if err = rows2.Scan(&s.ID, &s.Status, &s.TotalAmount, &s.ItemCount, &s.CreatedAt); err != nil {
				return nil, err
			}
			summaries = append(summaries, s)
		}
		if err = rows2.Err(); err != nil {
			return nil, err
		}
		return h.buildResult(summaries, q.PageSize), nil
	}

	query := `
		SELECT id, status, total_amount, item_count, created_at
		FROM orders_summary_view
		WHERE user_id = $1 AND ($2 = '' OR status = $2)
		  AND (created_at, id) < (
		      SELECT created_at, id FROM orders_summary_view WHERE id = $3
		  )
		ORDER BY created_at DESC, id DESC
		LIMIT $4`

	rows2, err := h.pool.Query(ctx, query, q.UserID, q.Status, q.PageToken, fetchSize)
	if err != nil {
		return nil, fmt.Errorf("listing orders with cursor: %w", err)
	}
	defer rows2.Close()

	_ = rows

	var summaries []OrderSummary
	for rows2.Next() {
		var s OrderSummary
		if err = rows2.Scan(&s.ID, &s.Status, &s.TotalAmount, &s.ItemCount, &s.CreatedAt); err != nil {
			return nil, err
		}
		summaries = append(summaries, s)
	}
	if err = rows2.Err(); err != nil {
		return nil, err
	}

	return h.buildResult(summaries, q.PageSize), nil
}

func (h *ListOrdersHandler) buildResult(summaries []OrderSummary, pageSize int) *ListOrdersResult {
	result := &ListOrdersResult{TotalCount: len(summaries)}
	if len(summaries) > pageSize {
		result.Orders = summaries[:pageSize]
		result.NextPageToken = summaries[pageSize-1].ID
	} else {
		result.Orders = summaries
	}
	return result
}

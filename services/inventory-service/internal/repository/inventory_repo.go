package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/nexus-platform/inventory-service/internal/domain"
)

type InventoryRepository interface {
	FindBySKU(ctx context.Context, sku string) (*domain.StockItem, error)
	FindByProductIDs(ctx context.Context, productIDs []string) (map[string]*domain.StockItem, error)
	UpdateWithOptimisticLock(ctx context.Context, item *domain.StockItem, expectedVersion int) error
	CreateReservation(ctx context.Context, r *domain.Reservation) error
	ReleaseReservation(ctx context.Context, orderID string) error
	ConfirmReservation(ctx context.Context, orderID string) error
}

type postgresInventoryRepository struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func NewInventoryRepository(pool *pgxpool.Pool, logger *zap.Logger) InventoryRepository {
	return &postgresInventoryRepository{pool: pool, logger: logger}
}

func (r *postgresInventoryRepository) FindBySKU(ctx context.Context, sku string) (*domain.StockItem, error) {
	ctx, span := otel.Tracer("inventory-service").Start(ctx, "InventoryRepo.FindBySKU")
	defer span.End()

	const q = `SELECT id, sku, product_id, quantity, reserved, quantity-reserved AS available, version, updated_at
	           FROM stock_items WHERE sku = $1`

	item := &domain.StockItem{}
	err := r.pool.QueryRow(ctx, q, sku).Scan(
		&item.ID, &item.SKU, &item.ProductID,
		&item.Quantity, &item.Reserved, &item.Available,
		&item.Version, &item.UpdatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, domain.ErrNotFound
	}
	return item, err
}

func (r *postgresInventoryRepository) FindByProductIDs(ctx context.Context, productIDs []string) (map[string]*domain.StockItem, error) {
	ctx, span := otel.Tracer("inventory-service").Start(ctx, "InventoryRepo.FindByProductIDs")
	defer span.End()

	const q = `SELECT id, sku, product_id, quantity, reserved, quantity-reserved AS available, version, updated_at
	           FROM stock_items WHERE product_id = ANY($1)`

	rows, err := r.pool.Query(ctx, q, productIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]*domain.StockItem)
	for rows.Next() {
		item := &domain.StockItem{}
		if err := rows.Scan(&item.ID, &item.SKU, &item.ProductID,
			&item.Quantity, &item.Reserved, &item.Available,
			&item.Version, &item.UpdatedAt); err != nil {
			return nil, err
		}
		result[item.ProductID] = item
	}
	return result, rows.Err()
}

// UpdateWithOptimisticLock uses a conditional UPDATE with version check.
// Returns ErrVersionMismatch if another writer modified the row concurrently.
func (r *postgresInventoryRepository) UpdateWithOptimisticLock(ctx context.Context, item *domain.StockItem, expectedVersion int) error {
	ctx, span := otel.Tracer("inventory-service").Start(ctx, "InventoryRepo.UpdateWithOptimisticLock")
	defer span.End()

	const q = `
		UPDATE stock_items
		SET quantity = $1, reserved = $2, version = $3, updated_at = $4
		WHERE id = $5 AND version = $6`

	tag, err := r.pool.Exec(ctx, q,
		item.Quantity, item.Reserved, item.Version, time.Now().UTC(),
		item.ID, expectedVersion,
	)
	if err != nil {
		return fmt.Errorf("updating stock item: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrVersionMismatch
	}
	return nil
}

func (r *postgresInventoryRepository) CreateReservation(ctx context.Context, res *domain.Reservation) error {
	ctx, span := otel.Tracer("inventory-service").Start(ctx, "InventoryRepo.CreateReservation")
	defer span.End()

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx,
		`INSERT INTO reservations (id, order_id, status, created_at, expires_at) VALUES ($1,$2,$3,$4,$5)`,
		res.ID, res.OrderID, string(res.Status), res.CreatedAt, res.ExpiresAt,
	)
	if err != nil {
		return fmt.Errorf("inserting reservation: %w", err)
	}

	for _, item := range res.Items {
		_, err = tx.Exec(ctx,
			`INSERT INTO reservation_items (reservation_id, sku, product_id, quantity) VALUES ($1,$2,$3,$4)`,
			res.ID, item.SKU, item.ProductID, item.Quantity,
		)
		if err != nil {
			return fmt.Errorf("inserting reservation item: %w", err)
		}
	}

	return tx.Commit(ctx)
}

func (r *postgresInventoryRepository) ReleaseReservation(ctx context.Context, orderID string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE reservations SET status = 'RELEASED', updated_at = NOW() WHERE order_id = $1`,
		orderID,
	)
	return err
}

func (r *postgresInventoryRepository) ConfirmReservation(ctx context.Context, orderID string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE reservations SET status = 'CONFIRMED', updated_at = NOW() WHERE order_id = $1`,
		orderID,
	)
	return err
}

package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/nexus-platform/payment-service/internal/domain"
)

type PaymentRepository interface {
	Create(ctx context.Context, p *domain.Payment) error
	Update(ctx context.Context, p *domain.Payment) error
	FindByID(ctx context.Context, id string) (*domain.Payment, error)
	FindByOrderID(ctx context.Context, orderID string) (*domain.Payment, error)
}

type postgresPaymentRepository struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func NewPaymentRepository(pool *pgxpool.Pool, logger *zap.Logger) PaymentRepository {
	return &postgresPaymentRepository{pool: pool, logger: logger}
}

func (r *postgresPaymentRepository) Create(ctx context.Context, p *domain.Payment) error {
	ctx, span := otel.Tracer("payment-service").Start(ctx, "PaymentRepo.Create")
	defer span.End()

	_, err := r.pool.Exec(ctx, `
		INSERT INTO payments (id, order_id, user_id, amount, currency, status, idempotency_key, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		p.ID, p.OrderID, p.UserID, p.Amount.String(), p.Currency,
		string(p.Status), p.IdempotencyKey, p.CreatedAt, p.UpdatedAt,
	)
	return err
}

func (r *postgresPaymentRepository) Update(ctx context.Context, p *domain.Payment) error {
	ctx, span := otel.Tracer("payment-service").Start(ctx, "PaymentRepo.Update")
	defer span.End()

	_, err := r.pool.Exec(ctx, `
		UPDATE payments SET status = $1, failure_reason = $2, processed_at = $3, updated_at = $4
		WHERE id = $5`,
		string(p.Status), p.FailureReason, p.ProcessedAt, p.UpdatedAt, p.ID,
	)
	return err
}

func (r *postgresPaymentRepository) FindByID(ctx context.Context, id string) (*domain.Payment, error) {
	ctx, span := otel.Tracer("payment-service").Start(ctx, "PaymentRepo.FindByID")
	defer span.End()

	p := &domain.Payment{}
	var amtStr string
	err := r.pool.QueryRow(ctx, `
		SELECT id, order_id, user_id, amount, currency, status, failure_reason, idempotency_key, processed_at, created_at, updated_at
		FROM payments WHERE id = $1`, id,
	).Scan(&p.ID, &p.OrderID, &p.UserID, &amtStr, &p.Currency,
		&p.Status, &p.FailureReason, &p.IdempotencyKey, &p.ProcessedAt, &p.CreatedAt, &p.UpdatedAt)

	if err == pgx.ErrNoRows {
		return nil, domain.ErrPaymentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("querying payment: %w", err)
	}

	p.Amount, _ = decimalFromString(amtStr)
	return p, nil
}

func (r *postgresPaymentRepository) FindByOrderID(ctx context.Context, orderID string) (*domain.Payment, error) {
	p := &domain.Payment{}
	var amtStr string
	err := r.pool.QueryRow(ctx, `
		SELECT id, order_id, user_id, amount, currency, status, failure_reason, idempotency_key, processed_at, created_at, updated_at
		FROM payments WHERE order_id = $1 ORDER BY created_at DESC LIMIT 1`, orderID,
	).Scan(&p.ID, &p.OrderID, &p.UserID, &amtStr, &p.Currency,
		&p.Status, &p.FailureReason, &p.IdempotencyKey, &p.ProcessedAt, &p.CreatedAt, &p.UpdatedAt)

	if err == pgx.ErrNoRows {
		return nil, domain.ErrPaymentNotFound
	}
	if err != nil {
		return nil, err
	}

	p.Amount, _ = decimalFromString(amtStr)
	return p, nil
}

func decimalFromString(s string) (interface{}, error) {
	return s, nil // simplified — use shopspring/decimal in full build
}

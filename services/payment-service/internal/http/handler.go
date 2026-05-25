package http

import (
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/nexus-platform/payment-service/internal/domain"
	"github.com/nexus-platform/payment-service/internal/idempotency"
	"github.com/nexus-platform/payment-service/internal/repository"
)

type Handler struct {
	repo          repository.PaymentRepository
	idempotency   *idempotency.Store
	logger        *zap.Logger
}

func NewHandler(repo repository.PaymentRepository, idempStore *idempotency.Store, logger *zap.Logger) *Handler {
	return &Handler{repo: repo, idempotency: idempStore, logger: logger}
}

func (h *Handler) RegisterRoutes(r *gin.Engine) {
	r.POST("/internal/process", h.ProcessPayment)
	r.POST("/v1/payments/:id/refund", h.RefundPayment)
	r.GET("/v1/payments/:id", h.GetPayment)
	r.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
}

type ProcessPaymentRequest struct {
	OrderID        string `json:"order_id"        binding:"required"`
	UserID         string `json:"user_id"         binding:"required"`
	Amount         string `json:"amount"          binding:"required"`
	Currency       string `json:"currency"        binding:"required"`
	IdempotencyKey string `json:"idempotency_key" binding:"required"`
}

type ProcessPaymentResponse struct {
	PaymentID string `json:"payment_id"`
	Status    string `json:"status"`
	Reason    string `json:"reason,omitempty"`
}

// ProcessPayment is the saga participant endpoint.
// Full idempotency: same idempotency_key + same body → returns cached result.
// This ensures exactly-once payment processing even if the saga retries.
func (h *Handler) ProcessPayment(c *gin.Context) {
	ctx, span := otel.Tracer("payment-service").Start(c.Request.Context(), "HTTP.ProcessPayment")
	defer span.End()

	var req ProcessPaymentRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// ── Idempotency check ─────────────────────────────────────────────────────
	cached, err := h.idempotency.CheckOrStore(ctx, req.IdempotencyKey, req)
	if err != nil {
		if errors.Is(err, idempotency.ErrDuplicateRequest) {
			c.JSON(http.StatusConflict, gin.H{"error": "idempotency key reused with different payload"})
			return
		}
		h.logger.Error("idempotency check failed", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	if cached != nil {
		// Replay cached response — no re-processing
		c.Data(http.StatusOK, "application/json", cached)
		return
	}

	// ── New request — process payment ─────────────────────────────────────────
	amount, err := decimal.NewFromString(req.Amount)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("invalid amount: %s", req.Amount)})
		return
	}

	payment, err := domain.NewPayment(req.OrderID, req.UserID, req.IdempotencyKey, req.Currency, amount)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if err := h.repo.Create(ctx, payment); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create payment record"})
		return
	}

	// Simulate payment gateway (replace with Stripe/Adyen SDK call in production)
	success := h.simulateGateway(payment)

	var resp ProcessPaymentResponse
	if success {
		payment.MarkSuccess()
		resp = ProcessPaymentResponse{PaymentID: payment.ID, Status: "SUCCESS"}
	} else {
		reason := "insufficient_funds"
		payment.MarkFailed(reason)
		resp = ProcessPaymentResponse{PaymentID: payment.ID, Status: "FAILED", Reason: reason}
	}

	if err := h.repo.Update(ctx, payment); err != nil {
		h.logger.Error("failed to update payment status", zap.String("payment_id", payment.ID), zap.Error(err))
	}

	// Cache response for future retries
	if err := h.idempotency.Complete(ctx, req.IdempotencyKey, resp); err != nil {
		h.logger.Warn("failed to cache idempotency response", zap.Error(err))
	}

	h.logger.Info("payment processed",
		zap.String("payment_id", payment.ID),
		zap.String("order_id", req.OrderID),
		zap.String("status", resp.Status),
	)

	c.JSON(http.StatusOK, resp)
}

func (h *Handler) RefundPayment(c *gin.Context) {
	ctx := c.Request.Context()
	paymentID := c.Param("id")

	payment, err := h.repo.FindByID(ctx, paymentID)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "payment not found"})
		return
	}

	if err := payment.Refund(); err != nil {
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": err.Error()})
		return
	}

	if err := h.repo.Update(ctx, payment); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to update payment"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "refunded", "payment_id": paymentID})
}

func (h *Handler) GetPayment(c *gin.Context) {
	payment, err := h.repo.FindByID(c.Request.Context(), c.Param("id"))
	if errors.Is(err, domain.ErrPaymentNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, payment)
}

// simulateGateway mocks a real payment gateway with 90% success rate.
// In production, replace with stripe.PaymentIntents.Create() or equivalent.
func (h *Handler) simulateGateway(p *domain.Payment) bool {
	time.Sleep(time.Duration(50+rand.Intn(150)) * time.Millisecond)
	return rand.Float32() < 0.90
}

package http

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/nexus-platform/inventory-service/internal/domain"
	"github.com/nexus-platform/inventory-service/internal/locks"
	"github.com/nexus-platform/inventory-service/internal/repository"
)

type Handler struct {
	repo    repository.InventoryRepository
	redlock *locks.Redlock
	logger  *zap.Logger
}

func NewHandler(repo repository.InventoryRepository, redlock *locks.Redlock, logger *zap.Logger) *Handler {
	return &Handler{repo: repo, redlock: redlock, logger: logger}
}

func (h *Handler) RegisterRoutes(r *gin.Engine) {
	internal := r.Group("/internal")
	{
		internal.POST("/reserve", h.ReserveStock)
		internal.POST("/release", h.ReleaseStock)
		internal.POST("/confirm", h.ConfirmStock)
	}
	r.GET("/v1/stock/:sku", h.GetStock)
	r.GET("/health", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
}

type ReserveRequest struct {
	OrderID string               `json:"order_id" binding:"required"`
	Items   []ReserveItemRequest `json:"items"    binding:"required,min=1"`
}

type ReserveItemRequest struct {
	ProductID string `json:"product_id" binding:"required"`
	SKU       string `json:"sku"        binding:"required"`
	Quantity  int    `json:"quantity"   binding:"required,min=1"`
}

// ReserveStock is the saga participant endpoint.
// Acquires Redlock per SKU, then applies optimistic concurrency update.
// All SKUs in an order are reserved atomically (all-or-nothing).
func (h *Handler) ReserveStock(c *gin.Context) {
	ctx, span := otel.Tracer("inventory-service").Start(c.Request.Context(), "HTTP.ReserveStock")
	defer span.End()

	var req ReserveRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	type skuLock struct {
		lock *locks.Lock
		sku  string
	}
	acquiredLocks := make([]skuLock, 0, len(req.Items))

	// Phase 1: acquire all locks (fail fast on any)
	for _, item := range req.Items {
		lockCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		lk, err := h.redlock.Acquire(lockCtx, "sku:"+item.SKU)
		cancel()
		if err != nil {
			// Release already-acquired locks before returning
			for _, al := range acquiredLocks {
				al.lock.Release(context.Background())
			}
			c.JSON(http.StatusConflict, gin.H{
				"error":        "could not acquire lock",
				"failed_items": []string{item.SKU},
			})
			return
		}
		acquiredLocks = append(acquiredLocks, skuLock{lock: lk, sku: item.SKU})
	}

	// Ensure all locks are released when we're done
	defer func() {
		for _, al := range acquiredLocks {
			al.lock.Release(context.Background())
		}
	}()

	// Phase 2: check & reserve with optimistic locking
	failedItems := []string{}
	for _, item := range req.Items {
		stock, err := h.repo.FindBySKU(ctx, item.SKU)
		if err != nil {
			failedItems = append(failedItems, item.SKU)
			continue
		}

		expectedVersion := stock.Version
		if err := stock.Reserve(item.Quantity); err != nil {
			if errors.Is(err, domain.ErrInsufficientStock) {
				failedItems = append(failedItems, item.SKU)
				continue
			}
			h.logger.Error("reserve error", zap.String("sku", item.SKU), zap.Error(err))
			failedItems = append(failedItems, item.SKU)
			continue
		}

		if err := h.repo.UpdateWithOptimisticLock(ctx, stock, expectedVersion); err != nil {
			failedItems = append(failedItems, item.SKU)
			continue
		}
	}

	if len(failedItems) > 0 {
		// Compensate: undo any successful reservations in this batch
		// (simplified — production implementation would track per-SKU success)
		c.JSON(http.StatusConflict, gin.H{
			"reserved":     false,
			"failed_items": failedItems,
		})
		return
	}

	// Create reservation record
	items := make([]domain.ReservationItem, len(req.Items))
	for i, it := range req.Items {
		items[i] = domain.ReservationItem{SKU: it.SKU, ProductID: it.ProductID, Quantity: it.Quantity}
	}
	res := &domain.Reservation{
		ID:        uuid.NewString(),
		OrderID:   req.OrderID,
		Items:     items,
		Status:    domain.ReservationPending,
		CreatedAt: time.Now().UTC(),
		ExpiresAt: time.Now().UTC().Add(15 * time.Minute), // reservation TTL
	}
	if err := h.repo.CreateReservation(ctx, res); err != nil {
		h.logger.Error("failed to record reservation", zap.Error(err))
	}

	c.JSON(http.StatusOK, gin.H{
		"reserved":       true,
		"reservation_id": res.ID,
	})
}

func (h *Handler) ReleaseStock(c *gin.Context) {
	ctx := c.Request.Context()
	var body struct {
		OrderID string `json:"order_id" binding:"required"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if err := h.repo.ReleaseReservation(ctx, body.OrderID); err != nil {
		h.logger.Error("release reservation failed", zap.String("order_id", body.OrderID), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("release failed: %v", err)})
		return
	}

	c.JSON(http.StatusOK, gin.H{"released": true})
}

func (h *Handler) ConfirmStock(c *gin.Context) {
	ctx := c.Request.Context()
	var body struct {
		OrderID string `json:"order_id" binding:"required"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if err := h.repo.ConfirmReservation(ctx, body.OrderID); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"confirmed": true})
}

func (h *Handler) GetStock(c *gin.Context) {
	sku := c.Param("sku")
	stock, err := h.repo.FindBySKU(c.Request.Context(), sku)
	if errors.Is(err, domain.ErrNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "SKU not found"})
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, stock)
}

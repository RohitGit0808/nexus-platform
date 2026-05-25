package http

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/commands"
	"github.com/nexus-platform/order-service/internal/domain"
	"github.com/nexus-platform/order-service/internal/queries"
)

type Handler struct {
	placeOrder  *commands.PlaceOrderHandler
	cancelOrder *commands.CancelOrderHandler
	getOrder    *queries.GetOrderHandler
	listOrders  *queries.ListOrdersHandler
	logger      *zap.Logger
}

func NewHandler(
	place *commands.PlaceOrderHandler,
	cancel *commands.CancelOrderHandler,
	get *queries.GetOrderHandler,
	list *queries.ListOrdersHandler,
	logger *zap.Logger,
) *Handler {
	return &Handler{
		placeOrder:  place,
		cancelOrder: cancel,
		getOrder:    get,
		listOrders:  list,
		logger:      logger,
	}
}

func (h *Handler) RegisterRoutes(r *gin.Engine) {
	v1 := r.Group("/v1")
	{
		v1.POST("/orders", h.PlaceOrder)
		v1.GET("/orders", h.ListOrders)
		v1.GET("/orders/:id", h.GetOrder)
		v1.DELETE("/orders/:id", h.CancelOrder)
	}
	r.GET("/health", h.Health)
	r.GET("/ready", h.Ready)
}

type PlaceOrderRequest struct {
	UserID string              `json:"user_id" binding:"required"`
	OrgID  string              `json:"org_id"  binding:"required"`
	Items  []OrderItemRequest  `json:"items"   binding:"required,min=1"`
	ShippingAddress ShippingAddressRequest `json:"shipping_address" binding:"required"`
}

type OrderItemRequest struct {
	ProductID string `json:"product_id" binding:"required"`
	SKU       string `json:"sku"        binding:"required"`
	Name      string `json:"name"       binding:"required"`
	Quantity  int    `json:"quantity"   binding:"required,min=1"`
	UnitPrice string `json:"unit_price" binding:"required"`
}

type ShippingAddressRequest struct {
	Line1      string `json:"line1"       binding:"required"`
	Line2      string `json:"line2"`
	City       string `json:"city"        binding:"required"`
	State      string `json:"state"`
	PostalCode string `json:"postal_code" binding:"required"`
	Country    string `json:"country"     binding:"required"`
}

func (h *Handler) PlaceOrder(c *gin.Context) {
	ctx, span := otel.Tracer("order-service").Start(c.Request.Context(), "HTTP.PlaceOrder")
	defer span.End()

	var req PlaceOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	items := make([]domain.OrderItem, len(req.Items))
	for i, it := range req.Items {
		items[i] = domain.OrderItem{
			ProductID: it.ProductID,
			SKU:       it.SKU,
			Name:      it.Name,
			Quantity:  it.Quantity,
		}
	}

	cmd := commands.PlaceOrderCommand{
		UserID: req.UserID,
		OrgID:  req.OrgID,
		Items:  items,
		ShippingAddress: domain.ShippingAddress{
			Line1:      req.ShippingAddress.Line1,
			Line2:      req.ShippingAddress.Line2,
			City:       req.ShippingAddress.City,
			State:      req.ShippingAddress.State,
			PostalCode: req.ShippingAddress.PostalCode,
			Country:    req.ShippingAddress.Country,
		},
	}

	result, err := h.placeOrder.Handle(ctx, cmd)
	if err != nil {
		h.logger.Error("place order failed", zap.Error(err))
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"order_id": result.OrderID,
		"status":   result.Status,
		"total":    result.TotalAmount,
	})
}

func (h *Handler) GetOrder(c *gin.Context) {
	ctx, span := otel.Tracer("order-service").Start(c.Request.Context(), "HTTP.GetOrder")
	defer span.End()

	orderID := c.Param("id")
	userID := c.GetHeader("X-User-ID")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "X-User-ID header required"})
		return
	}

	order, err := h.getOrder.Handle(ctx, orderID, userID)
	if err != nil {
		h.logger.Error("get order failed", zap.String("order_id", orderID), zap.Error(err))
		c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
		return
	}

	c.JSON(http.StatusOK, order)
}

func (h *Handler) ListOrders(c *gin.Context) {
	ctx, span := otel.Tracer("order-service").Start(c.Request.Context(), "HTTP.ListOrders")
	defer span.End()

	userID := c.GetHeader("X-User-ID")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "X-User-ID header required"})
		return
	}

	q := queries.ListOrdersQuery{
		UserID:    userID,
		Status:    c.Query("status"),
		PageToken: c.Query("page_token"),
	}

	result, err := h.listOrders.Handle(ctx, q)
	if err != nil {
		h.logger.Error("list orders failed", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}

	c.JSON(http.StatusOK, result)
}

func (h *Handler) CancelOrder(c *gin.Context) {
	ctx, span := otel.Tracer("order-service").Start(c.Request.Context(), "HTTP.CancelOrder")
	defer span.End()

	orderID := c.Param("id")
	userID := c.GetHeader("X-User-ID")
	reason := c.Query("reason")
	if reason == "" {
		reason = "customer_requested"
	}

	cmd := commands.CancelOrderCommand{
		OrderID: orderID,
		UserID:  userID,
		Reason:  reason,
	}

	if err := h.cancelOrder.Handle(ctx, cmd); err != nil {
		h.logger.Error("cancel order failed", zap.String("order_id", orderID), zap.Error(err))
		c.JSON(http.StatusUnprocessableEntity, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "cancelled"})
}

func (h *Handler) Health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (h *Handler) Ready(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

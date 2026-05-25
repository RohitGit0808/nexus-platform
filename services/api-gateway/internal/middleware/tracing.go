package middleware

import (
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
)

// Tracing injects an OpenTelemetry span for each request.
// The trace context is propagated to downstream services via W3C TraceContext headers.
func Tracing(serviceName string) gin.HandlerFunc {
	tracer := otel.Tracer(serviceName)
	propagator := otel.GetTextMapPropagator()

	return func(c *gin.Context) {
		// Extract any incoming trace context (e.g., from an upstream gateway or frontend)
		ctx := propagator.Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))

		spanName := c.FullPath()
		if spanName == "" {
			spanName = c.Request.URL.Path
		}

		ctx, span := tracer.Start(ctx, spanName)
		defer span.End()

		span.SetAttributes(
			semconv.HTTPMethod(c.Request.Method),
			semconv.HTTPTarget(c.Request.URL.Path),
			semconv.HTTPScheme(scheme(c.Request.TLS != nil)),
			attribute.String("http.client_ip", c.ClientIP()),
			attribute.String("request_id", c.GetHeader("X-Request-ID")),
		)

		// Inject updated trace context into outgoing request headers
		propagator.Inject(ctx, propagation.HeaderCarrier(c.Request.Header))

		// Store span context in Gin context so handlers can add attributes
		c.Request = c.Request.WithContext(ctx)

		c.Next()

		span.SetAttributes(
			semconv.HTTPStatusCode(c.Writer.Status()),
		)
	}
}

func scheme(isTLS bool) string {
	if isTLS {
		return "https"
	}
	return "http"
}

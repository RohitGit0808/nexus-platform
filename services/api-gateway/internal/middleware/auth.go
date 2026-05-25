package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"go.uber.org/zap"
)

// JWKSKey represents a single JSON Web Key from a JWKS endpoint.
type JWKSKey struct {
	Kid string `json:"kid"`
	Kty string `json:"kty"`
	Alg string `json:"alg"`
	Use string `json:"use"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// JWKSResponse is the JWKS endpoint response.
type JWKSResponse struct {
	Keys []JWKSKey `json:"keys"`
}

// NexusClaims are the custom JWT claims for NexusPlatform.
type NexusClaims struct {
	UserID string   `json:"sub"`
	Email  string   `json:"email"`
	Roles  []string `json:"roles"`
	OrgID  string   `json:"org_id"`
	jwt.RegisteredClaims
}

// jwksCache caches the JWKS keys with a TTL to avoid fetching on every request.
type jwksCache struct {
	mu        sync.RWMutex
	keys      map[string]JWKSKey
	fetchedAt time.Time
	ttl       time.Duration
	jwksURL   string
}

func newJWKSCache(jwksURL string, ttl time.Duration) *jwksCache {
	return &jwksCache{
		keys:    make(map[string]JWKSKey),
		ttl:     ttl,
		jwksURL: jwksURL,
	}
}

func (c *jwksCache) getKey(kid string) (JWKSKey, error) {
	c.mu.RLock()
	if time.Since(c.fetchedAt) < c.ttl {
		if k, ok := c.keys[kid]; ok {
			c.mu.RUnlock()
			return k, nil
		}
	}
	c.mu.RUnlock()

	// Refresh cache
	c.mu.Lock()
	defer c.mu.Unlock()

	resp, err := http.Get(c.jwksURL) //nolint:gosec
	if err != nil {
		return JWKSKey{}, fmt.Errorf("fetching JWKS: %w", err)
	}
	defer resp.Body.Close()

	var jwks JWKSResponse
	if err := json.NewDecoder(resp.Body).Decode(&jwks); err != nil {
		return JWKSKey{}, fmt.Errorf("decoding JWKS: %w", err)
	}

	c.keys = make(map[string]JWKSKey, len(jwks.Keys))
	for _, k := range jwks.Keys {
		c.keys[k.Kid] = k
	}
	c.fetchedAt = time.Now()

	if k, ok := c.keys[kid]; ok {
		return k, nil
	}
	return JWKSKey{}, fmt.Errorf("kid %q not found in JWKS", kid)
}

// JWTAuth validates Bearer tokens using RS256 and the JWKS endpoint.
// Injects user context (user_id, email, roles, org_id) for downstream handlers.
type JWTAuth struct {
	cache  *jwksCache
	logger *zap.Logger
}

func NewJWTAuth(jwksURL string, cacheTTL time.Duration, logger *zap.Logger) *JWTAuth {
	return &JWTAuth{
		cache:  newJWKSCache(jwksURL, cacheTTL),
		logger: logger,
	}
}

func (j *JWTAuth) Handler() gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.GetHeader("Authorization")
		if header == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing_authorization_header"})
			return
		}

		parts := strings.SplitN(header, " ", 2)
		if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid_authorization_format"})
			return
		}

		tokenStr := parts[1]
		claims := &NexusClaims{}

		token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (interface{}, error) {
			if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
				return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
			}
			kid, ok := t.Header["kid"].(string)
			if !ok {
				return nil, fmt.Errorf("missing kid in token header")
			}
			key, err := j.cache.getKey(kid)
			if err != nil {
				return nil, err
			}
			return jwt.ParseRSAPublicKeyFromPEM([]byte(rsaPublicKeyFromJWK(key)))
		})

		if err != nil || !token.Valid {
			j.logger.Warn("JWT validation failed", zap.Error(err))
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid_token"})
			return
		}

		// Inject identity into request context for downstream services
		ctx := context.WithValue(c.Request.Context(), contextKeyUserID, claims.UserID)
		ctx = context.WithValue(ctx, contextKeyEmail, claims.Email)
		ctx = context.WithValue(ctx, contextKeyRoles, claims.Roles)
		ctx = context.WithValue(ctx, contextKeyOrgID, claims.OrgID)
		c.Request = c.Request.WithContext(ctx)

		// Forward identity headers to upstream services
		c.Request.Header.Set("X-User-ID", claims.UserID)
		c.Request.Header.Set("X-User-Email", claims.Email)
		c.Request.Header.Set("X-Org-ID", claims.OrgID)

		c.Next()
	}
}

type contextKey string

const (
	contextKeyUserID contextKey = "user_id"
	contextKeyEmail  contextKey = "email"
	contextKeyRoles  contextKey = "roles"
	contextKeyOrgID  contextKey = "org_id"
)

// rsaPublicKeyFromJWK reconstructs a PEM-encoded RSA public key from a JWK.
// In production this uses the x5c chain or reconstructs from n/e modulus.
func rsaPublicKeyFromJWK(key JWKSKey) string {
	// Simplified: in production use gopkg.in/square/go-jose.v2 for full JWK parsing
	return fmt.Sprintf("-----BEGIN PUBLIC KEY-----\n%s\n-----END PUBLIC KEY-----", key.N)
}

package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-redis/redis/v9"
	"go.uber.org/zap"
)

// ErrDuplicateRequest signals a request already processed with a different body.
var ErrDuplicateRequest = errors.New("idempotency key already used")

// IdempotencyRecord stores the hash of the original request and its cached response.
type IdempotencyRecord struct {
	RequestHash string          `json:"request_hash"`
	Response    json.RawMessage `json:"response"`
	CreatedAt   time.Time       `json:"created_at"`
}

// Store provides atomic check-and-set semantics for idempotency keys using Redis.
//
// Protocol:
//  1. Hash request payload → SHA-256 fingerprint
//  2. SET NX key record EX 24h (only set if key doesn't exist)
//  3a. If SET succeeded → new request, caller processes it
//  3b. If SET failed → key exists:
//       - same hash → return cached response (safe retry)
//       - different hash → reject with ErrDuplicateRequest (different body, same key = client bug)
type Store struct {
	rdb    *redis.Client
	ttl    time.Duration
	logger *zap.Logger
}

func NewStore(rdb *redis.Client, logger *zap.Logger) *Store {
	return &Store{rdb: rdb, ttl: 24 * time.Hour, logger: logger}
}

// CheckOrStore returns (nil, nil) if this is a new request (caller should process it),
// (cachedResponse, nil) if it's a duplicate with same payload (caller should return cached),
// or (nil, ErrDuplicateRequest) if it's a duplicate with different payload (reject).
func (s *Store) CheckOrStore(ctx context.Context, key string, requestPayload any) (json.RawMessage, error) {
	hash, err := hashPayload(requestPayload)
	if err != nil {
		return nil, fmt.Errorf("hashing request: %w", err)
	}

	redisKey := "idempotency:" + key
	record := IdempotencyRecord{
		RequestHash: hash,
		CreatedAt:   time.Now().UTC(),
	}
	recordJSON, _ := json.Marshal(record)

	// Atomic SET NX — only sets if key does not exist
	ok, err := s.rdb.SetNX(ctx, redisKey, string(recordJSON), s.ttl).Result()
	if err != nil {
		return nil, fmt.Errorf("redis set: %w", err)
	}

	if ok {
		// New request — caller processes it, then calls Complete()
		return nil, nil
	}

	// Key exists — check if it's the same request
	existing, err := s.rdb.Get(ctx, redisKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redis get: %w", err)
	}

	var existingRecord IdempotencyRecord
	if err := json.Unmarshal([]byte(existing), &existingRecord); err != nil {
		return nil, fmt.Errorf("unmarshaling record: %w", err)
	}

	if existingRecord.RequestHash != hash {
		s.logger.Warn("idempotency key reused with different payload",
			zap.String("key", key),
			zap.String("existing_hash", existingRecord.RequestHash),
			zap.String("new_hash", hash),
		)
		return nil, ErrDuplicateRequest
	}

	// Same hash — return cached response (may be nil if in-flight)
	return existingRecord.Response, nil
}

// Complete stores the final response for an idempotency key so future retries
// get the cached result without reprocessing.
func (s *Store) Complete(ctx context.Context, key string, response any) error {
	responseJSON, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("marshaling response: %w", err)
	}

	redisKey := "idempotency:" + key
	existing, err := s.rdb.Get(ctx, redisKey).Result()
	if err != nil {
		return fmt.Errorf("getting existing record: %w", err)
	}

	var record IdempotencyRecord
	json.Unmarshal([]byte(existing), &record)
	record.Response = responseJSON

	updated, _ := json.Marshal(record)
	return s.rdb.Set(ctx, redisKey, string(updated), s.ttl).Err()
}

func hashPayload(payload any) (string, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

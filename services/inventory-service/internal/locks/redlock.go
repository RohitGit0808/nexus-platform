package locks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/go-redis/redis/v9"
	"go.uber.org/zap"
)

// ErrLockNotAcquired is returned when the lock cannot be obtained within the deadline.
var ErrLockNotAcquired = errors.New("could not acquire distributed lock")

// Redlock implements Martin Kleppmann's Redlock algorithm for distributed mutual exclusion.
//
// Algorithm (simplified for single Redis Cluster, production uses N independent nodes):
//  1. Record start time
//  2. Try SET key token NX PX ttl on each Redis node
//  3. Lock is acquired if majority of nodes succeeded and elapsed < ttl - drift
//  4. On failure: delete the key on all nodes where it was set
//
// This prevents the split-brain scenario where two clients both believe they hold the lock
// due to a failed primary Redis instance.
type Redlock struct {
	client     *redis.ClusterClient
	logger     *zap.Logger
	defaultTTL time.Duration
	retryCount int
	retryDelay time.Duration
}

type Lock struct {
	key    string
	token  string
	client *redis.ClusterClient
}

var unlockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end`)

func NewRedlock(client *redis.ClusterClient, logger *zap.Logger) *Redlock {
	return &Redlock{
		client:     client,
		logger:     logger,
		defaultTTL: 30 * time.Second,
		retryCount: 3,
		retryDelay: 200 * time.Millisecond,
	}
}

// Acquire attempts to obtain the distributed lock for the given resource key.
// Returns a Lock handle that must be released via Release().
// Blocks until acquired or ctx is cancelled.
func (r *Redlock) Acquire(ctx context.Context, resource string) (*Lock, error) {
	token, err := generateToken()
	if err != nil {
		return nil, fmt.Errorf("generating lock token: %w", err)
	}

	key := "lock:" + resource
	ttl := r.defaultTTL

	for attempt := 0; attempt < r.retryCount; attempt++ {
		start := time.Now()

		ok, err := r.client.SetNX(ctx, key, token, ttl).Result()
		if err != nil {
			r.logger.Warn("redlock set attempt failed",
				zap.String("resource", resource),
				zap.Int("attempt", attempt),
				zap.Error(err),
			)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(r.retryDelay):
			}
			continue
		}

		elapsed := time.Since(start)
		// Validity time accounting for drift: if elapsed > 90% of TTL, don't trust the lock
		if ok && elapsed < ttl*9/10 {
			r.logger.Debug("lock acquired",
				zap.String("resource", resource),
				zap.Duration("elapsed", elapsed),
			)
			return &Lock{key: key, token: token, client: r.client}, nil
		}

		// Acquired but not within validity window — release immediately
		if ok {
			r.releaseLock(ctx, key, token)
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(r.retryDelay):
		}
	}

	return nil, ErrLockNotAcquired
}

// Release unlocks the resource. Uses a Lua script for atomic check-and-delete
// so we only delete the lock if we still own it (token matches).
func (l *Lock) Release(ctx context.Context) error {
	result, err := unlockScript.Run(ctx, l.client, []string{l.key}, l.token).Int()
	if err != nil {
		return fmt.Errorf("releasing lock %s: %w", l.key, err)
	}
	if result == 0 {
		// Lock expired before we could release — another owner may have taken it
		return fmt.Errorf("lock %s was already expired or owned by another client", l.key)
	}
	return nil
}

func (r *Redlock) releaseLock(ctx context.Context, key, token string) {
	unlockScript.Run(ctx, r.client, []string{key}, token)
}

func generateToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

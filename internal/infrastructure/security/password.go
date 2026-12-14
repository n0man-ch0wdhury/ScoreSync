// Package security implements password hashing (Argon2id) and access tokens
// (JWT, HS256).
package security

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/argon2"

	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// ArgonParams are Argon2id cost parameters.
type ArgonParams struct {
	MemoryKiB   uint32
	Iterations  uint32
	Parallelism uint8
	SaltLen     uint32
	KeyLen      uint32
}

// DefaultArgonParams is the OWASP baseline: m=19 MiB, t=2, p=1.
func DefaultArgonParams() ArgonParams {
	return ArgonParams{MemoryKiB: 19 * 1024, Iterations: 2, Parallelism: 1, SaltLen: 16, KeyLen: 32}
}

// ErrMalformedHash is returned for stored hashes that cannot be parsed.
var ErrMalformedHash = errors.New("malformed password hash")

// Argon2Hasher hashes passwords as PHC strings:
//
//	$argon2id$v=19$m=19456,t=2,p=1$<salt>$<hash>
//
// Each hash allocates MemoryKiB of RAM, so concurrent hashing is bounded by a
// semaphore; excess requests queue (respecting their context) instead of
// exhausting memory under a login storm.
type Argon2Hasher struct {
	params  ArgonParams
	sem     chan struct{}
	dummy   string
	metrics *observability.Metrics
}

// NewArgon2Hasher builds a hasher allowing `concurrency` simultaneous hashes.
func NewArgon2Hasher(p ArgonParams, concurrency int, metrics *observability.Metrics) (*Argon2Hasher, error) {
	if p.SaltLen == 0 {
		p.SaltLen = 16
	}
	if p.KeyLen == 0 {
		p.KeyLen = 32
	}
	if concurrency < 1 {
		concurrency = 1
	}
	h := &Argon2Hasher{params: p, sem: make(chan struct{}, concurrency), metrics: metrics}
	dummy, err := h.encode("timing-equalisation-dummy-password")
	if err != nil {
		return nil, err
	}
	h.dummy = dummy
	return h, nil
}

func (h *Argon2Hasher) acquire(ctx context.Context) error {
	start := time.Now()
	select {
	case h.sem <- struct{}{}:
		if h.metrics != nil {
			h.metrics.PasswordHashWait.Observe(time.Since(start).Seconds())
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Argon2Hasher) release() { <-h.sem }

// Hash returns a PHC-encoded Argon2id hash.
func (h *Argon2Hasher) Hash(ctx context.Context, password string) (string, error) {
	if err := h.acquire(ctx); err != nil {
		return "", err
	}
	defer h.release()
	return h.encode(password)
}

func (h *Argon2Hasher) encode(password string) (string, error) {
	salt := make([]byte, h.params.SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("salt: %w", err)
	}
	key := argon2.IDKey([]byte(password), salt, h.params.Iterations, h.params.MemoryKiB, h.params.Parallelism, h.params.KeyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, h.params.MemoryKiB, h.params.Iterations, h.params.Parallelism,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(key)), nil
}

// Verify checks password against encoded in constant time and reports
// whether the hash should be upgraded to the current parameters.
func (h *Argon2Hasher) Verify(ctx context.Context, password, encoded string) (bool, bool, error) {
	p, salt, want, err := decode(encoded)
	if err != nil {
		return false, false, err
	}
	if err := h.acquire(ctx); err != nil {
		return false, false, err
	}
	got := argon2.IDKey([]byte(password), salt, p.Iterations, p.MemoryKiB, p.Parallelism, uint32(len(want)))
	h.release()
	if subtle.ConstantTimeCompare(got, want) != 1 {
		return false, false, nil
	}
	needsRehash := p.MemoryKiB != h.params.MemoryKiB || p.Iterations != h.params.Iterations ||
		p.Parallelism != h.params.Parallelism || uint32(len(want)) != h.params.KeyLen
	return true, needsRehash, nil
}

// VerifyDummy performs a full-cost verification against a fixed hash.
func (h *Argon2Hasher) VerifyDummy(ctx context.Context, password string) {
	_, _, _ = h.Verify(ctx, password, h.dummy)
}

func decode(encoded string) (ArgonParams, []byte, []byte, error) {
	parts := strings.Split(encoded, "$")
	// ["", "argon2id", "v=19", "m=..,t=..,p=..", salt, hash]
	if len(parts) != 6 || parts[1] != "argon2id" {
		return ArgonParams{}, nil, nil, ErrMalformedHash
	}
	var version int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &version); err != nil || version != argon2.Version {
		return ArgonParams{}, nil, nil, ErrMalformedHash
	}
	var p ArgonParams
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &p.MemoryKiB, &p.Iterations, &p.Parallelism); err != nil {
		return ArgonParams{}, nil, nil, ErrMalformedHash
	}
	// Refuse absurd stored parameters (a tampered row must not DoS the host).
	if p.MemoryKiB == 0 || p.MemoryKiB > 1<<20 || p.Iterations == 0 || p.Iterations > 20 || p.Parallelism == 0 {
		return ArgonParams{}, nil, nil, ErrMalformedHash
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil || len(salt) < 8 {
		return ArgonParams{}, nil, nil, ErrMalformedHash
	}
	key, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(key) < 16 {
		return ArgonParams{}, nil, nil, ErrMalformedHash
	}
	return p, salt, key, nil
}

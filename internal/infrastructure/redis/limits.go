package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// --- Rate limiting (GCRA) -------------------------------------------------------

// gcraScript implements the Generic Cell Rate Algorithm: one key per
// identity storing the theoretical arrival time (TAT). It permits `burst`
// requests instantly and then one per `interval`, and computes an exact
// retry-after. Redis' clock (TIME) is used so all API instances agree.
var gcraScript = newScript("gcra", `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
local interval = tonumber(ARGV[1])
local tolerance = tonumber(ARGV[2])
local tat = tonumber(redis.call('GET', KEYS[1]) or now)
if tat < now then tat = now end
local new_tat = tat + interval
local allow_at = new_tat - tolerance
if allow_at > now then
  return {0, math.ceil(allow_at - now), 0}
end
redis.call('SET', KEYS[1], new_tat, 'PX', math.ceil(new_tat - now) + 1)
return {1, 0, math.floor((tolerance - (new_tat - now)) / interval)}
`)

// Policy is a rate: Rate events per Period with a Burst allowance.
type Policy struct {
	Name   string
	Rate   float64
	Period time.Duration
	Burst  int
}

// Decision is the limiter's verdict.
type Decision struct {
	Allowed    bool
	Remaining  int64
	RetryAfter time.Duration
	Limit      int
}

// RateLimiter is a distributed GCRA limiter shared by all API instances.
type RateLimiter struct {
	rdb goredis.UniversalClient
}

func NewRateLimiter(rdb goredis.UniversalClient) *RateLimiter { return &RateLimiter{rdb: rdb} }

// Allow consumes one token for identity under policy p.
func (l *RateLimiter) Allow(ctx context.Context, p Policy, identity string) (Decision, error) {
	if p.Rate <= 0 || p.Burst < 1 {
		return Decision{Allowed: true, Limit: p.Burst}, nil
	}
	intervalMs := float64(p.Period.Milliseconds()) / p.Rate
	tolerance := intervalMs * float64(p.Burst)
	key := "ratelimit:" + p.Name + ":" + identity
	res, err := gcraScript.Run(ctx, l.rdb, []string{key}, intervalMs, tolerance).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("rate limit %s: %w", p.Name, err)
	}
	if len(res) != 3 {
		return Decision{}, errors.New("rate limit: unexpected reply")
	}
	return Decision{
		Allowed:    res[0] == 1,
		RetryAfter: time.Duration(res[1]) * time.Millisecond,
		Remaining:  max(0, res[2]),
		Limit:      p.Burst,
	}, nil
}

// --- Brute-force protection -----------------------------------------------------

// recordFailureScript increments a failure counter within a window and sets
// a lockout key when the threshold is reached.
var recordFailureScript = newScript("login_failure", `
local n = redis.call('INCR', KEYS[1])
if n == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
if n >= tonumber(ARGV[2]) then
  redis.call('SET', KEYS[2], '1', 'PX', ARGV[3])
  redis.call('DEL', KEYS[1])
end
return n
`)

// LoginGuard locks an account after MaxFailures failed logins within Window
// (per normalised email) and an IP after 10× that, for Lockout.
type LoginGuard struct {
	rdb         goredis.UniversalClient
	maxFailures int
	window      time.Duration
	lockout     time.Duration
}

func NewLoginGuard(rdb goredis.UniversalClient, maxFailures int, window, lockout time.Duration) *LoginGuard {
	return &LoginGuard{rdb: rdb, maxFailures: maxFailures, window: window, lockout: lockout}
}

// Keys hash the email so Redis never stores addresses (PII) in key names.
func emailID(email string) string {
	h := sha256.Sum256([]byte(email))
	return hex.EncodeToString(h[:16])
}

func (g *LoginGuard) keys(kind, id string) (fail, lock string) {
	return "auth:login_fail:" + kind + ":" + id, "auth:login_lock:" + kind + ":" + id
}

// Check returns the remaining lockout, or 0.
func (g *LoginGuard) Check(ctx context.Context, email, ip string) (time.Duration, error) {
	_, acctLock := g.keys("acct", emailID(email))
	_, ipLock := g.keys("ip", ip)
	var a, b *goredis.DurationCmd
	_, err := g.rdb.Pipelined(ctx, func(p goredis.Pipeliner) error {
		a = p.PTTL(ctx, acctLock)
		b = p.PTTL(ctx, ipLock)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return max(a.Val(), b.Val(), 0), nil
}

func (g *LoginGuard) RecordFailure(ctx context.Context, email, ip string) error {
	af, al := g.keys("acct", emailID(email))
	inf, inl := g.keys("ip", ip)
	w, lock := g.window.Milliseconds(), g.lockout.Milliseconds()
	run := func() error {
		_, err := g.rdb.Pipelined(ctx, func(p goredis.Pipeliner) error {
			recordFailureScript.EvalSha(ctx, p, []string{af, al}, w, g.maxFailures, lock)
			recordFailureScript.EvalSha(ctx, p, []string{inf, inl}, w, g.maxFailures*10, lock)
			return nil
		})
		return err
	}
	err := run()
	if isNoScript(err) { // script cache was flushed: load once and retry once
		if lerr := recordFailureScript.Load(ctx, g.rdb).Err(); lerr != nil {
			return lerr
		}
		err = run()
	}
	return err
}

// Reset clears the account's failure counter after a successful login.
func (g *LoginGuard) Reset(ctx context.Context, email string) error {
	f, _ := g.keys("acct", emailID(email))
	return g.rdb.Del(ctx, f).Err()
}

// --- Session denylist -----------------------------------------------------------

// Denylist marks session ids whose access tokens must be rejected before
// they expire (logout, token theft, suspension).
type Denylist struct {
	rdb goredis.UniversalClient
}

func NewDenylist(rdb goredis.UniversalClient) *Denylist { return &Denylist{rdb: rdb} }

func (d *Denylist) Revoke(ctx context.Context, sid uuid.UUID, ttl time.Duration) error {
	return d.rdb.Set(ctx, "auth:revoked_sid:"+sid.String(), "1", ttl+time.Minute).Err()
}

func (d *Denylist) IsRevoked(ctx context.Context, sid uuid.UUID) (bool, error) {
	n, err := d.rdb.Exists(ctx, "auth:revoked_sid:"+sid.String()).Result()
	return n == 1, err
}

// --- Pub/Sub ---------------------------------------------------------------------

// SubscribeUpdates delivers the board names from leaderboard change
// notifications until ctx is cancelled. go-redis transparently reconnects
// the subscription; notifications missed during a reconnect only delay the
// next SSE refresh, they never corrupt state.
func SubscribeUpdates(ctx context.Context, rdb goredis.UniversalClient, log *slog.Logger, fn func(boards []string)) {
	sub := rdb.Subscribe(ctx, UpdatesChannel)
	defer func() { _ = sub.Close() }()
	ch := sub.Channel(goredis.WithChannelSize(1024))
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var body struct {
				Boards []string `json:"boards"`
			}
			if err := json.Unmarshal([]byte(msg.Payload), &body); err != nil {
				log.Warn("bad leaderboard update message", "error", err)
				continue
			}
			fn(body.Boards)
		}
	}
}

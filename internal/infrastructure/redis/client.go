// Package redis implements the ranking engine (sorted sets + Lua), rate
// limiting, brute-force protection, the session denylist and pub/sub.
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	goredis "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// Options configures the client.
type Options struct {
	Addr         string
	Username     string
	Password     string
	DB           int
	TLS          bool
	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// NewClient creates a pooled client, instruments it, and verifies connectivity.
func NewClient(ctx context.Context, o Options, metrics *observability.Metrics) (*goredis.Client, error) {
	opts := &goredis.Options{
		Addr:            o.Addr,
		Username:        o.Username,
		Password:        o.Password,
		DB:              o.DB,
		PoolSize:        o.PoolSize,
		MinIdleConns:    o.MinIdleConns,
		DialTimeout:     o.DialTimeout,
		ReadTimeout:     o.ReadTimeout,
		WriteTimeout:    o.WriteTimeout,
		PoolTimeout:     o.ReadTimeout + time.Second,
		MaxRetries:      2,
		ConnMaxIdleTime: 5 * time.Minute,
		Protocol:        2, // RESP2: script replies are stable across server versions
	}
	if o.TLS {
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	c := goredis.NewClient(opts)
	if metrics != nil {
		c.AddHook(&hook{metrics: metrics})
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Ping(pctx).Err(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return c, nil
}

// scriptNames maps script SHA1 to a readable name for metrics labels. It is
// written only during package initialisation and read-only afterwards.
var scriptNames = map[string]string{}

func newScript(name, src string) *goredis.Script {
	s := goredis.NewScript(src)
	scriptNames[s.Hash()] = name
	return s
}

// hook records per-command latency, errors and a span per command/pipeline.
type hook struct {
	metrics *observability.Metrics
}

func (h *hook) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func cmdLabel(cmd goredis.Cmder) string {
	name := cmd.Name()
	switch name {
	case "evalsha", "evalsha_ro", "eval", "eval_ro":
		if args := cmd.Args(); len(args) > 1 {
			if sha, ok := args[1].(string); ok {
				if n, ok := scriptNames[sha]; ok {
					return "script:" + n
				}
			}
		}
	}
	return name
}

func isRealError(err error) bool {
	return err != nil && !errors.Is(err, goredis.Nil)
}

func (h *hook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		label := cmdLabel(cmd)
		ctx, span := observability.Tracer().Start(ctx, "redis "+label,
			trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("db.system", "redis")))
		start := time.Now()
		err := next(ctx, cmd)
		h.metrics.RedisDuration.WithLabelValues(label).Observe(time.Since(start).Seconds())
		if isRealError(err) {
			h.metrics.RedisErrors.WithLabelValues(label).Inc()
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
		return err
	}
}

func (h *hook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		ctx, span := observability.Tracer().Start(ctx, "redis pipeline",
			trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.Int("db.redis.pipeline_length", len(cmds))))
		start := time.Now()
		err := next(ctx, cmds)
		h.metrics.RedisDuration.WithLabelValues("pipeline").Observe(time.Since(start).Seconds())
		for _, c := range cmds {
			if isRealError(c.Err()) {
				h.metrics.RedisErrors.WithLabelValues(cmdLabel(c)).Inc()
			}
		}
		if isRealError(err) {
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
		return err
	}
}

// PoolCollector exports go-redis connection-pool statistics.
type PoolCollector struct {
	client                             *goredis.Client
	total, idle, hits, misses, timeout *prometheus.Desc
}

func NewPoolCollector(c *goredis.Client) *PoolCollector {
	d := func(n, h string) *prometheus.Desc { return prometheus.NewDesc("scoresync_redis_pool_"+n, h, nil, nil) }
	return &PoolCollector{
		client:  c,
		total:   d("total_connections", "Open connections."),
		idle:    d("idle_connections", "Idle connections."),
		hits:    d("hits_total", "Times a free connection was found in the pool."),
		misses:  d("misses_total", "Times a free connection was not found in the pool."),
		timeout: d("timeouts_total", "Times a wait for a connection timed out."),
	}
}

func (p *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{p.total, p.idle, p.hits, p.misses, p.timeout} {
		ch <- d
	}
}

func (p *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	s := p.client.PoolStats()
	ch <- prometheus.MustNewConstMetric(p.total, prometheus.GaugeValue, float64(s.TotalConns))
	ch <- prometheus.MustNewConstMetric(p.idle, prometheus.GaugeValue, float64(s.IdleConns))
	ch <- prometheus.MustNewConstMetric(p.hits, prometheus.CounterValue, float64(s.Hits))
	ch <- prometheus.MustNewConstMetric(p.misses, prometheus.CounterValue, float64(s.Misses))
	ch <- prometheus.MustNewConstMetric(p.timeout, prometheus.CounterValue, float64(s.Timeouts))
}

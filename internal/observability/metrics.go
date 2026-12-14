package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const namespace = "scoresync"

// Metrics groups every application metric. It uses its own registry (not the
// global default) so tests can create isolated instances.
type Metrics struct {
	Registry *prometheus.Registry

	HTTPRequests *prometheus.CounterVec
	HTTPDuration *prometheus.HistogramVec
	HTTPInFlight prometheus.Gauge
	HTTPShed     prometheus.Counter

	ScoreSubmissions   *prometheus.CounterVec
	LeaderboardUpdates *prometheus.CounterVec
	LeaderboardReads   *prometheus.CounterVec

	RedisDuration *prometheus.HistogramVec
	RedisErrors   *prometheus.CounterVec
	DBDuration    *prometheus.HistogramVec
	DBErrors      *prometheus.CounterVec

	WorkerJobs      *prometheus.CounterVec
	WorkerFailures  *prometheus.CounterVec
	WorkerDuration  *prometheus.HistogramVec
	OutboxEvents    *prometheus.CounterVec
	OutboxBacklog   prometheus.Gauge
	OutboxOldestAge prometheus.Gauge
	OutboxDead      prometheus.Gauge
	OutboxLag       prometheus.Histogram
	ReconcileDrift  *prometheus.CounterVec
	Rebuilds        *prometheus.CounterVec

	SSEClients       prometheus.Gauge
	SSEDropped       prometheus.Counter
	RateLimited      *prometheus.CounterVec
	LoginFailures    prometheus.Counter
	FailOpen         *prometheus.CounterVec
	PasswordHashWait prometheus.Histogram
}

// NewMetrics creates and registers all collectors, including Go runtime and
// process metrics.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	latency := []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

	m := &Metrics{Registry: reg}
	f := factory{reg}

	m.HTTPRequests = f.counterVec("http_requests_total", "HTTP requests by method, route pattern and status.", "method", "route", "status")
	m.HTTPDuration = f.histVec("http_request_duration_seconds", "HTTP request latency by route pattern.", latency, "method", "route")
	m.HTTPInFlight = f.gauge("http_in_flight_requests", "HTTP requests currently being served.")
	m.HTTPShed = f.counter("http_load_shed_total", "Requests rejected by the in-flight limiter.")

	m.ScoreSubmissions = f.counterVec("score_submissions_total", "Score submissions by result (accepted, replayed, rejected, error).", "result")
	m.LeaderboardUpdates = f.counterVec("leaderboard_updates_total", "Board updates applied to Redis by source (fastpath, worker, rebuild) and result.", "source", "result")
	m.LeaderboardReads = f.counterVec("leaderboard_reads_total", "Leaderboard reads by kind and source (live, archive).", "kind", "source")

	m.RedisDuration = f.histVec("redis_operation_duration_seconds", "Redis command latency.", latency, "command")
	m.RedisErrors = f.counterVec("redis_errors_total", "Redis command errors.", "command")
	m.DBDuration = f.histVec("db_operation_duration_seconds", "PostgreSQL query latency by named query.", latency, "query")
	m.DBErrors = f.counterVec("db_errors_total", "PostgreSQL query errors by named query.", "query")

	m.WorkerJobs = f.counterVec("worker_jobs_total", "Background job runs by job and result.", "job", "result")
	m.WorkerFailures = f.counterVec("worker_failures_total", "Background job failures.", "job")
	m.WorkerDuration = f.histVec("worker_job_duration_seconds", "Background job run duration.", []float64{.001, .01, .05, .1, .5, 1, 5, 15, 60, 300}, "job")
	m.OutboxEvents = f.counterVec("outbox_events_total", "Outbox events handled by type and result (processed, retried, dead).", "event_type", "result")
	m.OutboxBacklog = f.gauge("outbox_backlog", "Pending outbox events.")
	m.OutboxOldestAge = f.gauge("outbox_oldest_pending_age_seconds", "Age of the oldest pending outbox event.")
	m.OutboxDead = f.gauge("outbox_dead_events", "Outbox events in the dead-letter state.")
	m.OutboxLag = f.hist("outbox_processing_lag_seconds", "Time from event creation to successful processing.", []float64{.005, .01, .025, .05, .1, .25, .5, 1, 5, 30, 120, 600})
	m.ReconcileDrift = f.counterVec("leaderboard_reconcile_drift_total", "Boards found inconsistent with PostgreSQL.", "scope")
	m.Rebuilds = f.counterVec("leaderboard_rebuilds_total", "Board rebuilds by scope and result.", "scope", "result")

	m.SSEClients = f.gauge("sse_active_connections", "Open server-sent-event streams.")
	m.SSEDropped = f.counter("sse_dropped_clients_total", "SSE clients disconnected for being too slow.")
	m.RateLimited = f.counterVec("rate_limited_total", "Requests rejected by rate limiting, by policy.", "policy")
	m.LoginFailures = f.counter("login_failures_total", "Failed login attempts.")
	m.FailOpen = f.counterVec("fail_open_total", "Security checks skipped because a dependency was unavailable.", "check")
	m.PasswordHashWait = f.hist("password_hash_queue_seconds", "Time spent waiting for a password hashing slot.", latency)
	return m
}

type factory struct{ reg prometheus.Registerer }

func (f factory) counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help})
	f.reg.MustRegister(c)
	return c
}

func (f factory) counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help}, labels)
	f.reg.MustRegister(c)
	return c
}

func (f factory) gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help})
	f.reg.MustRegister(g)
	return g
}

func (f factory) hist(name, help string, buckets []float64) prometheus.Histogram {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: namespace, Name: name, Help: help, Buckets: buckets})
	f.reg.MustRegister(h)
	return h
}

func (f factory) histVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: namespace, Name: name, Help: help, Buckets: buckets}, labels)
	f.reg.MustRegister(h)
	return h
}

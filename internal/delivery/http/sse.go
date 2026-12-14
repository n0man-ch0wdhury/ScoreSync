package http

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// ErrTooManyStreams is returned when the instance's SSE capacity is full.
var ErrTooManyStreams = errors.New("too many open streams")

// HubConfig bounds the real-time fan-out.
type HubConfig struct {
	MaxClients       int
	CoalesceInterval time.Duration
	TopN             int
	Heartbeat        time.Duration
}

// PageFunc fetches a leaderboard page (LeaderboardService.Page).
type PageFunc func(ctx context.Context, b domain.Board, offset, limit int64) (*domain.Page, error)

// SubscribeFunc delivers changed board names until ctx ends.
type SubscribeFunc func(ctx context.Context, fn func(boards []string))

// Hub fans leaderboard changes out to SSE clients.
//
// Scaling properties: each API instance holds ONE Redis subscription; change
// notifications only mark boards dirty, and every CoalesceInterval each dirty
// board is read from Redis ONCE and the result broadcast to all of its
// subscribers. Redis load is therefore O(boards × instances), independent
// of the number of connected clients. Each client has a small buffer; a
// client that cannot keep up is disconnected (it will reconnect and get a
// fresh snapshot) rather than slowing everyone down.
type Hub struct {
	page      PageFunc
	subscribe SubscribeFunc
	cfg       HubConfig
	log       *slog.Logger
	metrics   *observability.Metrics

	mu      sync.Mutex
	boards  map[string]*boardSubs
	clients int
	closed  bool
}

type boardSubs struct {
	board   domain.Board
	clients map[*sseClient]struct{}
	dirty   bool
}

type sseClient struct {
	ch   chan []byte
	done chan struct{}
	once sync.Once
}

func (c *sseClient) close() { c.once.Do(func() { close(c.done) }) }

func NewHub(page PageFunc, subscribe SubscribeFunc, cfg HubConfig, log *slog.Logger, metrics *observability.Metrics) *Hub {
	if cfg.CoalesceInterval <= 0 {
		cfg.CoalesceInterval = 500 * time.Millisecond
	}
	if cfg.TopN <= 0 {
		cfg.TopN = 10
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 20 * time.Second
	}
	return &Hub{page: page, subscribe: subscribe, cfg: cfg, log: log, metrics: metrics, boards: map[string]*boardSubs{}}
}

// Run subscribes to change notifications and broadcasts until ctx ends.
func (h *Hub) Run(ctx context.Context) {
	if h.subscribe != nil {
		go h.subscribe(ctx, h.markDirty)
	}
	t := time.NewTicker(h.cfg.CoalesceInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			h.CloseAll()
			return
		case <-t.C:
			h.flush(ctx)
		}
	}
}

func (h *Hub) markDirty(names []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, n := range names {
		if bs, ok := h.boards[n]; ok {
			bs.dirty = true
		}
	}
}

func (h *Hub) flush(ctx context.Context) {
	type job struct {
		board   domain.Board
		clients []*sseClient
	}
	h.mu.Lock()
	var jobs []job
	for _, bs := range h.boards {
		if !bs.dirty {
			continue
		}
		bs.dirty = false
		j := job{board: bs.board, clients: make([]*sseClient, 0, len(bs.clients))}
		for c := range bs.clients {
			j.clients = append(j.clients, c)
		}
		jobs = append(jobs, j)
	}
	h.mu.Unlock()

	for _, j := range jobs {
		payload, err := h.Snapshot(ctx, j.board)
		if err != nil {
			h.log.WarnContext(ctx, "sse snapshot failed", "board", j.board.String(), "error", err)
			continue
		}
		for _, c := range j.clients {
			select {
			case c.ch <- payload:
			default:
				h.metrics.SSEDropped.Inc()
				c.close()
			}
		}
	}
}

// Snapshot renders the board's current top N as an SSE payload.
func (h *Hub) Snapshot(ctx context.Context, b domain.Board) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	p, err := h.page(ctx, b, 0, int64(h.cfg.TopN))
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(toPageDTO(p)); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// Subscribe registers a client for a board.
func (h *Hub) Subscribe(b domain.Board) (*sseClient, func(), error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, ErrTooManyStreams
	}
	if h.cfg.MaxClients > 0 && h.clients >= h.cfg.MaxClients {
		return nil, nil, ErrTooManyStreams
	}
	name := b.String()
	bs, ok := h.boards[name]
	if !ok {
		bs = &boardSubs{board: b, clients: map[*sseClient]struct{}{}}
		h.boards[name] = bs
	}
	c := &sseClient{ch: make(chan []byte, 4), done: make(chan struct{})}
	bs.clients[c] = struct{}{}
	h.clients++
	h.metrics.SSEClients.Inc()

	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			delete(bs.clients, c)
			if len(bs.clients) == 0 {
				delete(h.boards, name)
			}
			h.clients--
			h.metrics.SSEClients.Dec()
			c.close()
		})
	}
	return c, unsubscribe, nil
}

// CloseAll disconnects every client (graceful shutdown: streaming handlers
// never go idle, so http.Server.Shutdown would otherwise wait for them).
func (h *Hub) CloseAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, bs := range h.boards {
		for c := range bs.clients {
			c.close()
		}
	}
}

// serveStream implements the SSE endpoint for one board.
func (s *Server) serveStream(w http.ResponseWriter, r *http.Request, b domain.Board) {
	client, unsubscribe, err := s.hub.Subscribe(b)
	if err != nil {
		w.Header().Set("Retry-After", "5")
		writeError(w, r, http.StatusServiceUnavailable, "stream_capacity", "too many open streams, retry later")
		return
	}
	defer unsubscribe()

	rc := http.NewResponseController(w)
	// The server's WriteTimeout would kill long-lived streams; each write
	// below sets its own short deadline instead.
	_ = rc.SetWriteDeadline(time.Time{})

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // disable NGINX buffering
	w.WriteHeader(http.StatusOK)

	send := func(chunks ...[]byte) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		for _, c := range chunks {
			// text/event-stream carrying server-encoded JSON, never rendered as HTML.
			if _, err := w.Write(c); err != nil { //nolint:gosec // G705: not an HTML context
				return false
			}
		}
		return rc.Flush() == nil
	}
	event := func(payload []byte) bool {
		return send([]byte("event: leaderboard\ndata: "), payload, []byte("\n\n"))
	}

	if !send([]byte("retry: 3000\n\n")) {
		return
	}
	if snap, err := s.hub.Snapshot(r.Context(), b); err == nil {
		if !event(snap) {
			return
		}
	} else {
		s.log.WarnContext(r.Context(), "initial sse snapshot failed", "error", err)
	}

	heartbeat := time.NewTicker(s.hub.cfg.Heartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-client.done:
			return
		case payload := <-client.ch:
			if !event(payload) {
				return
			}
		case <-heartbeat.C:
			if !send([]byte(": ping\n\n")) {
				return
			}
		}
	}
}

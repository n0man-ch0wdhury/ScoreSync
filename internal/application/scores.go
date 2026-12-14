package application

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/netip"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
	"github.com/n0man-ch0wdhury/scoresync/internal/observability"
)

// ScoreConfig tunes the write path.
type ScoreConfig struct {
	// SyncApply applies the leaderboard update right after commit (fast path).
	// The outbox remains the guarantee; this only reduces latency.
	SyncApply        bool
	SyncApplyTimeout time.Duration
	Retention        domain.Retention
}

// ScoreService records submissions.
type ScoreService struct {
	tx      TxManager
	users   UserRepository
	games   GameRepository
	comps   CompetitionRepository
	scores  ScoreRepository
	outbox  OutboxRepository
	board   LeaderboardStore
	cal     domain.Calendar
	clock   Clock
	cfg     ScoreConfig
	log     *slog.Logger
	metrics *observability.Metrics
}

func NewScoreService(tx TxManager, users UserRepository, games GameRepository, comps CompetitionRepository, scores ScoreRepository, outbox OutboxRepository,
	board LeaderboardStore, cal domain.Calendar, clock Clock, cfg ScoreConfig,
	log *slog.Logger, metrics *observability.Metrics) *ScoreService {
	if cfg.SyncApplyTimeout <= 0 {
		cfg.SyncApplyTimeout = 500 * time.Millisecond
	}
	if cfg.Retention == nil {
		cfg.Retention = domain.DefaultRetention()
	}
	return &ScoreService{tx: tx, users: users, games: games, comps: comps, scores: scores, outbox: outbox, board: board,
		cal: cal, clock: clock, cfg: cfg, log: log, metrics: metrics}
}

type SubmitInput struct {
	GameID         uuid.UUID
	Score          int64
	IdempotencyKey string
	ClientIP       netip.Addr
}

// Leaderboard sync states reported to the client.
const (
	SyncApplied  = "applied"  // Redis already reflects the submission
	SyncPending  = "pending"  // the outbox worker will apply it shortly
	SyncReplayed = "replayed" // idempotent replay of an earlier request
)

type SubmitResult struct {
	Submission *domain.Submission
	Stats      *domain.Stats // all-time stats after this submission
	Game       *domain.Game
	Replayed   bool
	SyncStatus string
	Standing   *domain.Standing // game all-time standing, when available
	// Competitions lists the live competitions this submission counted toward.
	Competitions []domain.Competition
}

// Submit validates and records a score. The submission, the per-period
// aggregates and the outbox event commit atomically; Redis is updated
// afterwards (fast path) and, regardless, by the outbox worker.
func (s *ScoreService) Submit(ctx context.Context, p *Principal, in SubmitInput) (*SubmitResult, error) {
	ctx, span := observability.Tracer().Start(ctx, "ScoreService.Submit",
		trace.WithAttributes(attribute.String("game.id", in.GameID.String())))
	defer span.End()

	if err := domain.ValidateIdempotencyKey(in.IdempotencyKey); err != nil {
		s.metrics.ScoreSubmissions.WithLabelValues("rejected").Inc()
		return nil, err
	}
	now := domain.SubmissionTime(s.clock.Now())
	periods := []domain.Period{
		s.cal.AllTime(),
		s.cal.PeriodAt(domain.PeriodDaily, now),
		s.cal.PeriodAt(domain.PeriodWeekly, now),
		s.cal.PeriodAt(domain.PeriodMonthly, now),
	}
	reqHash := domain.SubmissionRequestHash(in.GameID, in.Score)

	res := &SubmitResult{}
	var event domain.ScoreRecorded
	var eventID int64

	err := s.tx.WithinTx(ctx, func(ctx context.Context) error {
		// 1. Replay check first: a retried request must succeed even if the
		// game has since been deactivated.
		if done, err := s.replay(ctx, p.UserID, in, reqHash, res); done || err != nil {
			return err
		}
		// Defence in depth: a suspended account cannot submit even if its
		// access token is still within its lifetime.
		user, err := s.users.GetByID(ctx, p.UserID)
		if err != nil {
			return err
		}
		if !user.IsActive() {
			return domain.NewError(domain.CodeAccountSuspended, "account is suspended")
		}
		game, err := s.games.GetByID(ctx, in.GameID)
		if err != nil {
			return err
		}
		if !game.AcceptsSubmissions() {
			return domain.NewError(domain.CodeGameInactive, "game is not accepting submissions")
		}
		if err := game.ValidateScore(in.Score); err != nil {
			return err
		}
		// Shared lock: concurrent submissions never block each other, but a
		// competition being created or re-windowed (exclusive lock) waits for
		// this transaction, so its backfill can never miss this submission.
		if err := s.comps.LockGameShared(ctx, game.ID); err != nil {
			return err
		}
		live, err := s.comps.LiveForGame(ctx, game.ID, now)
		if err != nil {
			return err
		}
		sub := &domain.Submission{
			ID: uuid.Must(uuid.NewV7()), UserID: p.UserID, GameID: in.GameID, Score: in.Score,
			IdempotencyKey: in.IdempotencyKey, RequestHash: reqHash, ClientIP: in.ClientIP, SubmittedAt: now,
		}
		inserted, err := s.scores.InsertSubmission(ctx, sub)
		if err != nil {
			return err
		}
		if !inserted {
			// A concurrent request with the same key committed first.
			done, err := s.replay(ctx, p.UserID, in, reqHash, res)
			if err == nil && !done {
				err = fmt.Errorf("idempotency key conflict but no prior submission found")
			}
			return err
		}
		stats, err := s.scores.UpsertStats(ctx, sub, periods, game.LowerIsBetter())
		if err != nil {
			return err
		}
		compStats, err := s.comps.UpsertEntries(ctx, sub, live, game.LowerIsBetter())
		if err != nil {
			return err
		}
		event = domain.NewScoreRecorded(sub, game, stats, s.cal)
		for i, c := range live {
			v, at := compStats[i].LeaderboardValue(game.ScoringStrategy)
			event.Competitions = append(event.Competitions, domain.CompetitionValue{
				CompetitionID: c.ID, StartsAt: c.StartsAt, EndsAt: c.EndsAt, Value: v, AchievedAt: at,
			})
		}
		res.Competitions = live
		if eventID, err = s.outbox.Enqueue(ctx, domain.EventScoreRecorded, event, observability.InjectTraceContext(ctx)); err != nil {
			return err
		}
		res.Submission, res.Stats, res.Game = sub, &stats[0], game
		return nil
	})
	if err != nil {
		if domain.CodeOf(err) != "" {
			s.metrics.ScoreSubmissions.WithLabelValues("rejected").Inc()
		} else {
			s.metrics.ScoreSubmissions.WithLabelValues("error").Inc()
		}
		return nil, err
	}

	if res.Replayed {
		s.metrics.ScoreSubmissions.WithLabelValues("replayed").Inc()
		res.SyncStatus = SyncReplayed
	} else {
		s.metrics.ScoreSubmissions.WithLabelValues("accepted").Inc()
		res.SyncStatus = SyncPending
		if s.cfg.SyncApply {
			s.fastPath(ctx, eventID, &event, res)
		}
	}
	s.attachStanding(ctx, res)
	return res, nil
}

// replay fills res from an earlier submission with the same key. done=true
// means the request was a replay (or a conflicting reuse, returned as err).
func (s *ScoreService) replay(ctx context.Context, userID uuid.UUID, in SubmitInput, reqHash []byte, res *SubmitResult) (bool, error) {
	prev, err := s.scores.GetByIdempotencyKey(ctx, userID, in.IdempotencyKey)
	if domain.IsCode(err, domain.CodeNotFound) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	if !bytes.Equal(prev.RequestHash, reqHash) {
		return true, domain.NewError(domain.CodeIdempotencyReuse,
			"Idempotency-Key was already used for a different request")
	}
	game, err := s.games.GetByID(ctx, prev.GameID)
	if err != nil {
		return true, err
	}
	stats, err := s.scores.GetStats(ctx, userID, prev.GameID, s.cal.AllTime())
	if err != nil {
		return true, err
	}
	res.Submission, res.Stats, res.Game, res.Replayed = prev, stats, game, true
	return true, nil
}

// fastPath applies the event to Redis immediately after commit. Any failure
// is left to the outbox worker; the client has already been served.
func (s *ScoreService) fastPath(ctx context.Context, eventID int64, ev *domain.ScoreRecorded, res *SubmitResult) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.SyncApplyTimeout)
	defer cancel()
	updates, err := ev.BoardUpdates(s.cal, s.cfg.Retention)
	if err == nil {
		err = s.board.Apply(ctx, updates)
	}
	if err != nil {
		s.metrics.LeaderboardUpdates.WithLabelValues("fastpath", "error").Inc()
		s.log.WarnContext(ctx, "fast-path leaderboard update failed; outbox will retry", "event_id", eventID, "error", err)
		return
	}
	s.metrics.LeaderboardUpdates.WithLabelValues("fastpath", "applied").Inc()
	res.SyncStatus = SyncApplied
	if err := s.outbox.MarkProcessed(ctx, eventID); err != nil {
		// Harmless: the worker will re-apply idempotently.
		s.log.WarnContext(ctx, "mark outbox event processed", "event_id", eventID, "error", err)
	}
	boards := make([]domain.Board, 0, len(updates))
	for _, u := range updates {
		boards = append(boards, u.Board)
	}
	if err := s.board.Publish(ctx, boards); err != nil {
		s.log.WarnContext(ctx, "publish leaderboard change", "error", err)
	}
}

func (s *ScoreService) attachStanding(ctx context.Context, res *SubmitResult) {
	if res.SyncStatus == SyncPending {
		return // Redis may not reflect the submission yet
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.SyncApplyTimeout)
	defer cancel()
	st, err := s.board.Standing(ctx, domain.BoardFor(res.Game, s.cal.AllTime()), res.Submission.UserID, 0)
	if err != nil {
		s.log.WarnContext(ctx, "standing after submit", "error", err)
		return
	}
	res.Standing = st
}

// MyScore is the caller's state in one game.
type MyScore struct {
	Game     *domain.Game
	Stats    *domain.Stats
	Standing *domain.Standing
}

// Mine returns the caller's all-time stats and live standing for a game.
func (s *ScoreService) Mine(ctx context.Context, p *Principal, gameID uuid.UUID) (*MyScore, error) {
	g, err := s.games.GetByID(ctx, gameID)
	if err != nil {
		return nil, err
	}
	st, err := s.scores.GetStats(ctx, p.UserID, gameID, s.cal.AllTime())
	if err != nil {
		if domain.IsCode(err, domain.CodeNotFound) {
			return nil, domain.ErrNotFound("score for this game")
		}
		return nil, err
	}
	standing, err := s.board.Standing(ctx, domain.BoardFor(g, s.cal.AllTime()), p.UserID, 0)
	if err != nil {
		s.log.WarnContext(ctx, "standing unavailable", "error", err)
	}
	return &MyScore{Game: g, Stats: st, Standing: standing}, nil
}

// History lists submissions for a game. Users see their own; admins may
// request another user's history.
func (s *ScoreService) History(ctx context.Context, p *Principal, gameID uuid.UUID, target uuid.UUID, page PageRequest) ([]domain.Submission, string, error) {
	if target == uuid.Nil {
		target = p.UserID
	}
	if target != p.UserID && !p.IsAdmin() {
		return nil, "", domain.ErrForbidden("cannot view another user's history")
	}
	if _, err := s.games.GetByID(ctx, gameID); err != nil {
		return nil, "", err
	}
	return s.scores.History(ctx, target, gameID, page)
}

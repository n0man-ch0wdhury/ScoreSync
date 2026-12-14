package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// UpdatesChannel carries "these boards changed" notifications for SSE fan-out.
const UpdatesChannel = "leaderboard:updates"

// Key layout. Every key of one board shares the board's hash tag, so the
// multi-key scripts below are valid on Redis Cluster.
//
//	{leaderboard:<board>}      ZSET  member = <inverted-ms>|<user-id>, score = rank value
//	                                 (the game value, negated for lower-is-better games,
//	                                 so "higher score ranks first" holds for every board)
//	{leaderboard:<board>}:m    HASH  user-id -> current member
//	{leaderboard:<board>}:c    HASH  user-id:game-id -> "value:contribution" (global boards)
func boardKey(b domain.Board) string { return "{leaderboard:" + b.String() + "}" }
func membersKey(base string) string  { return base + ":m" }
func contribKey(base string) string  { return base + ":c" }

// applyGameScript sets a user's value on a single-source board if, and only
// if, it is strictly greater than the stored one. An equal value keeps the
// existing (earlier) tie-break timestamp. Idempotent and order-insensitive.
var applyGameScript = newScript("apply_game", `
local cur = redis.call('HGET', KEYS[2], ARGV[1])
local v = tonumber(ARGV[2])
if cur then
  local s = redis.call('ZSCORE', KEYS[1], cur)
  if s and tonumber(s) >= v then return 0 end
  redis.call('ZREM', KEYS[1], cur)
end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[3])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
if ARGV[4] ~= '0' then
  redis.call('PEXPIREAT', KEYS[1], ARGV[4])
  redis.call('PEXPIREAT', KEYS[2], ARGV[4])
end
return 1
`)

// applyGlobalScript folds one game's value into a user's global points.
// The contrib hash remembers each (user, game) value and contribution, so
// only a strictly greater value changes anything and the delta is exact.
// The member keeps the latest achievement time across games (the smaller
// inverted prefix), matching max(achieved_at) in SQL.
var applyGlobalScript = newScript("apply_global", `
local field = ARGV[1] .. ':' .. ARGV[2]
local prev = redis.call('HGET', KEYS[3], field)
local v = tonumber(ARGV[3])
local oldC = 0
if prev then
  local sep = string.find(prev, ':', 1, true)
  if tonumber(string.sub(prev, 1, sep - 1)) >= v then return 0 end
  oldC = tonumber(string.sub(prev, sep + 1))
end
redis.call('HSET', KEYS[3], field, ARGV[3] .. ':' .. ARGV[4])
local total = tonumber(ARGV[4]) - oldC
local member = ARGV[5]
local cur = redis.call('HGET', KEYS[2], ARGV[1])
if cur then
  local s = redis.call('ZSCORE', KEYS[1], cur)
  if s then total = total + tonumber(s) end
  if string.sub(cur, 1, 13) < string.sub(member, 1, 13) then
    member = string.sub(cur, 1, 13) .. string.sub(member, 14)
  end
  redis.call('ZREM', KEYS[1], cur)
end
redis.call('ZADD', KEYS[1], total, member)
redis.call('HSET', KEYS[2], ARGV[1], member)
if ARGV[6] ~= '0' then
  redis.call('PEXPIREAT', KEYS[1], ARGV[6])
  redis.call('PEXPIREAT', KEYS[2], ARGV[6])
  redis.call('PEXPIREAT', KEYS[3], ARGV[6])
end
return 1
`)

// standingScript returns rank, score, size and neighbours in one round trip
// without touching other users. Read-only, so it may run on replicas.
var standingScript = newScript("standing", `#!lua flags=no-writes
local m = redis.call('HGET', KEYS[2], ARGV[1])
if not m then return false end
local r = redis.call('ZREVRANK', KEYS[1], m)
if not r then return false end
local s = redis.call('ZSCORE', KEYS[1], m)
local n = redis.call('ZCARD', KEYS[1])
local rad = tonumber(ARGV[2])
local start = r - rad
if start < 0 then start = 0 end
local around = {}
if rad > 0 then
  around = redis.call('ZRANGE', KEYS[1], start, r + rad, 'REV', 'WITHSCORES')
end
return {r, s, n, start, m, around}
`)

// removeScript deletes a user from a board (suspension).
var removeScript = newScript("remove_user", `
local m = redis.call('HGET', KEYS[2], ARGV[1])
if m then
  redis.call('ZREM', KEYS[1], m)
  redis.call('HDEL', KEYS[2], ARGV[1])
end
for i = 2, #ARGV do
  redis.call('HDEL', KEYS[3], ARGV[1] .. ':' .. ARGV[i])
end
return 1
`)

var allScripts = []*goredis.Script{applyGameScript, applyGlobalScript, standingScript, removeScript}

// LeaderboardStore implements application.LeaderboardStore.
type LeaderboardStore struct {
	rdb goredis.UniversalClient
}

func NewLeaderboardStore(rdb goredis.UniversalClient) *LeaderboardStore {
	return &LeaderboardStore{rdb: rdb}
}

// LoadScripts preloads every script so pipelined EVALSHA calls succeed.
func (s *LeaderboardStore) LoadScripts(ctx context.Context) error {
	for _, sc := range allScripts {
		if err := sc.Load(ctx, s.rdb).Err(); err != nil {
			return fmt.Errorf("load script: %w", err)
		}
	}
	return nil
}

func isNoScript(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT")
}

// pipelined runs build against a pipeline, reloading scripts and retrying
// once if the server lost them (restart, SCRIPT FLUSH, failover).
func (s *LeaderboardStore) pipelined(ctx context.Context, build func(goredis.Pipeliner) []goredis.Cmder) ([]goredis.Cmder, error) {
	for attempt := 0; ; attempt++ {
		pipe := s.rdb.Pipeline()
		cmds := build(pipe)
		_, err := pipe.Exec(ctx)
		noScript := false
		for _, c := range cmds {
			if isNoScript(c.Err()) {
				noScript = true
				break
			}
		}
		if noScript && attempt == 0 {
			if lerr := s.LoadScripts(ctx); lerr != nil {
				return nil, lerr
			}
			continue
		}
		if err != nil && !errors.Is(err, goredis.Nil) && !anyCmdErr(cmds) {
			return nil, err // transport-level failure
		}
		return cmds, nil
	}
}

func anyCmdErr(cmds []goredis.Cmder) bool {
	for _, c := range cmds {
		if c.Err() != nil {
			return true
		}
	}
	return false
}

func expireArg(t time.Time) string {
	if t.IsZero() {
		return "0"
	}
	return strconv.FormatInt(t.UnixMilli(), 10)
}

func (s *LeaderboardStore) queueUpdate(ctx context.Context, pipe goredis.Pipeliner, u *domain.BoardUpdate) goredis.Cmder {
	base := boardKey(u.Board)
	member := domain.EncodeMember(u.UserID, u.AchievedAt)
	// Rank values make "strictly better" mean "strictly greater" for every
	// game, so the scripts below need no knowledge of sort order.
	value := strconv.FormatInt(domain.RankValue(u.Value, u.LowerIsBetter), 10)
	if u.Board.Scope == domain.ScopeGlobal {
		return applyGlobalScript.EvalSha(ctx, pipe, []string{base, membersKey(base), contribKey(base)},
			u.UserID.String(), u.GameID.String(), value, strconv.FormatInt(u.Contribution, 10), member, expireArg(u.ExpireAt))
	}
	return applyGameScript.EvalSha(ctx, pipe, []string{base, membersKey(base)},
		u.UserID.String(), value, member, expireArg(u.ExpireAt))
}

// Apply applies updates atomically per board in one round trip.
func (s *LeaderboardStore) Apply(ctx context.Context, updates []domain.BoardUpdate) error {
	return s.ApplyGroups(ctx, [][]domain.BoardUpdate{updates})[0]
}

// ApplyGroups pipelines every update of every group and reports the first
// error per group, so one bad event never blocks a batch.
func (s *LeaderboardStore) ApplyGroups(ctx context.Context, groups [][]domain.BoardUpdate) []error {
	errs := make([]error, len(groups))
	owner := make([]int, 0, 8*len(groups))
	cmds, err := s.pipelined(ctx, func(pipe goredis.Pipeliner) []goredis.Cmder {
		owner = owner[:0]
		var cmds []goredis.Cmder
		for gi, g := range groups {
			for i := range g {
				if verr := g[i].Validate(); verr != nil {
					if errs[gi] == nil {
						errs[gi] = verr
					}
					continue
				}
				cmds = append(cmds, s.queueUpdate(ctx, pipe, &g[i]))
				owner = append(owner, gi)
			}
		}
		return cmds
	})
	if err != nil {
		for i := range errs {
			if errs[i] == nil {
				errs[i] = err
			}
		}
		return errs
	}
	for i, c := range cmds {
		if c.Err() != nil && errs[owner[i]] == nil {
			errs[owner[i]] = c.Err()
		}
	}
	return errs
}

// Top returns ranks offset+1 .. offset+limit and the board size.
func (s *LeaderboardStore) Top(ctx context.Context, b domain.Board, offset, limit int64) ([]domain.Entry, int64, error) {
	key := boardKey(b)
	var rng *goredis.ZSliceCmd
	var card *goredis.IntCmd
	_, err := s.rdb.Pipelined(ctx, func(p goredis.Pipeliner) error {
		rng = p.ZRangeArgsWithScores(ctx, goredis.ZRangeArgs{Key: key, Start: offset, Stop: offset + limit - 1, Rev: true})
		card = p.ZCard(ctx, key)
		return nil
	})
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, 0, fmt.Errorf("top %s: %w", b, err)
	}
	entries := make([]domain.Entry, 0, len(rng.Val()))
	for i, z := range rng.Val() {
		e, err := entryFrom(z.Member, z.Score, offset+int64(i)+1, b.LowerIsBetter)
		if err != nil {
			return nil, 0, err
		}
		entries = append(entries, e)
	}
	return entries, card.Val(), nil
}

// entryFrom decodes a sorted-set entry, turning the stored rank value back
// into the game value.
func entryFrom(member any, score float64, rank int64, lowerIsBetter bool) (domain.Entry, error) {
	m, _ := member.(string)
	uid, at, err := domain.DecodeMember(m)
	if err != nil {
		return domain.Entry{}, fmt.Errorf("decode member %q: %w", m, err)
	}
	return domain.Entry{Rank: rank, UserID: uid, Score: domain.RankValue(int64(score), lowerIsBetter), AchievedAt: at}, nil
}

// Standing returns nil when the user is not on the board.
func (s *LeaderboardStore) Standing(ctx context.Context, b domain.Board, userID uuid.UUID, radius int64) (*domain.Standing, error) {
	base := boardKey(b)
	res, err := standingScript.RunRO(ctx, s.rdb, []string{base, membersKey(base)}, userID.String(), radius).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("standing %s: %w", b, err)
	}
	return parseStanding(b, userID, res)
}

// Standings looks up one user on many boards in a single round trip.
func (s *LeaderboardStore) Standings(ctx context.Context, boards []domain.Board, userID uuid.UUID) ([]*domain.Standing, error) {
	cmds, err := s.pipelined(ctx, func(pipe goredis.Pipeliner) []goredis.Cmder {
		out := make([]goredis.Cmder, len(boards))
		for i, b := range boards {
			base := boardKey(b)
			out[i] = standingScript.EvalShaRO(ctx, pipe, []string{base, membersKey(base)}, userID.String(), 0)
		}
		return out
	})
	if err != nil {
		return nil, err
	}
	out := make([]*domain.Standing, len(boards))
	for i, c := range cmds {
		res, err := c.(*goredis.Cmd).Result()
		if errors.Is(err, goredis.Nil) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("standing %s: %w", boards[i], err)
		}
		if out[i], err = parseStanding(boards[i], userID, res); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func parseStanding(b domain.Board, userID uuid.UUID, res any) (*domain.Standing, error) {
	arr, ok := res.([]any)
	if !ok || len(arr) != 6 {
		return nil, fmt.Errorf("standing: unexpected reply %T", res)
	}
	rank0, _ := arr[0].(int64)
	scoreStr, _ := arr[1].(string)
	total, _ := arr[2].(int64)
	start, _ := arr[3].(int64)
	member, _ := arr[4].(string)
	score, err := strconv.ParseFloat(scoreStr, 64)
	if err != nil {
		return nil, fmt.Errorf("standing: bad score %q", scoreStr)
	}
	_, at, err := domain.DecodeMember(member)
	if err != nil {
		return nil, err
	}
	st := &domain.Standing{
		Board: b, UserID: userID, Rank: rank0 + 1, Score: domain.RankValue(int64(score), b.LowerIsBetter), AchievedAt: at, Total: total,
		Percentile: domain.Percentile(rank0+1, total),
	}
	around, _ := arr[5].([]any)
	for i := 0; i+1 < len(around); i += 2 {
		sc, err := strconv.ParseFloat(fmt.Sprint(around[i+1]), 64)
		if err != nil {
			return nil, fmt.Errorf("standing: bad neighbour score")
		}
		e, err := entryFrom(around[i], sc, start+int64(i/2)+1, b.LowerIsBetter)
		if err != nil {
			return nil, err
		}
		st.Neighbors = append(st.Neighbors, e)
	}
	return st, nil
}

// Count returns ZCARD (0 when the board does not exist).
func (s *LeaderboardStore) Count(ctx context.Context, b domain.Board) (int64, error) {
	n, err := s.rdb.ZCard(ctx, boardKey(b)).Result()
	if err != nil {
		return 0, fmt.Errorf("count %s: %w", b, err)
	}
	return n, nil
}

// Remove deletes a user (and, on global boards, their per-game
// contributions) from a board.
func (s *LeaderboardStore) Remove(ctx context.Context, b domain.Board, userID uuid.UUID, gameIDs []uuid.UUID) error {
	base := boardKey(b)
	args := make([]any, 0, len(gameIDs)+1)
	args = append(args, userID.String())
	if b.Scope == domain.ScopeGlobal {
		for _, g := range gameIDs {
			args = append(args, g.String())
		}
	}
	if err := removeScript.Run(ctx, s.rdb, []string{base, membersKey(base), contribKey(base)}, args...).Err(); err != nil && !errors.Is(err, goredis.Nil) {
		return fmt.Errorf("remove from %s: %w", b, err)
	}
	return nil
}

// DeleteBoard removes a board and its auxiliary hashes.
func (s *LeaderboardStore) DeleteBoard(ctx context.Context, b domain.Board) error {
	base := boardKey(b)
	if err := s.rdb.Del(ctx, base, membersKey(base), contribKey(base)).Err(); err != nil {
		return fmt.Errorf("delete board %s: %w", b, err)
	}
	return nil
}

// Publish announces changed boards to every API instance.
func (s *LeaderboardStore) Publish(ctx context.Context, boards []domain.Board) error {
	if len(boards) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(boards))
	names := make([]string, 0, len(boards))
	for _, b := range boards {
		n := b.String()
		if _, ok := seen[n]; !ok {
			seen[n] = struct{}{}
			names = append(names, n)
		}
	}
	msg, err := json.Marshal(struct {
		Boards []string `json:"boards"`
	}{names})
	if err != nil {
		return err
	}
	return s.rdb.Publish(ctx, UpdatesChannel, msg).Err()
}

// --- Rebuild -------------------------------------------------------------------

const (
	builderFlushEvery = 1000
	builderTempTTL    = time.Hour // orphaned temp keys from a crashed build expire
)

// boardBuilder streams a replacement board into temporary keys (same hash
// tag) and swaps them in with RENAME inside MULTI, so readers never observe
// a partially built board.
type boardBuilder struct {
	rdb      goredis.UniversalClient
	board    domain.Board
	expireAt time.Time
	live     [3]string // zset, members, contrib
	tmp      [3]string
	pipe     goredis.Pipeliner
	queued   int
	rows     int

	// global aggregation state (rows arrive grouped by user)
	curUser   uuid.UUID
	curTotal  int64
	curLatest time.Time
}

func (s *LeaderboardStore) NewBuilder(ctx context.Context, b domain.Board, expireAt time.Time) (application.BoardBuilder, error) {
	base := boardKey(b)
	nonce := uuid.NewString()[:8]
	bb := &boardBuilder{
		rdb: s.rdb, board: b, expireAt: expireAt,
		live: [3]string{base, membersKey(base), contribKey(base)},
		tmp:  [3]string{base + ":rebuild:" + nonce, membersKey(base) + ":rebuild:" + nonce, contribKey(base) + ":rebuild:" + nonce},
		pipe: s.rdb.Pipeline(),
	}
	if err := s.rdb.Del(ctx, bb.tmp[:]...).Err(); err != nil {
		return nil, fmt.Errorf("builder init: %w", err)
	}
	return bb, nil
}

func (bb *boardBuilder) Add(ctx context.Context, row application.SeedRow) error {
	bb.rows++
	if bb.board.Scope != domain.ScopeGlobal {
		member := domain.EncodeMember(row.UserID, row.AchievedAt)
		bb.pipe.ZAdd(ctx, bb.tmp[0], goredis.Z{Score: float64(domain.RankValue(row.Value, row.LowerIsBetter)), Member: member})
		bb.pipe.HSet(ctx, bb.tmp[1], row.UserID.String(), member)
		bb.queued += 2
		return bb.maybeFlush(ctx)
	}
	if row.UserID != bb.curUser {
		bb.emitUser(ctx)
		bb.curUser, bb.curTotal, bb.curLatest = row.UserID, 0, time.Time{}
	}
	bb.curTotal = min(bb.curTotal+row.Contribution, domain.MaxExactScore)
	if row.AchievedAt.After(bb.curLatest) {
		bb.curLatest = row.AchievedAt
	}
	bb.pipe.HSet(ctx, bb.tmp[2], row.UserID.String()+":"+row.GameID.String(),
		strconv.FormatInt(domain.RankValue(row.Value, row.LowerIsBetter), 10)+":"+strconv.FormatInt(row.Contribution, 10))
	bb.queued++
	return bb.maybeFlush(ctx)
}

func (bb *boardBuilder) emitUser(ctx context.Context) {
	if bb.curUser == uuid.Nil {
		return
	}
	member := domain.EncodeMember(bb.curUser, bb.curLatest)
	bb.pipe.ZAdd(ctx, bb.tmp[0], goredis.Z{Score: float64(bb.curTotal), Member: member})
	bb.pipe.HSet(ctx, bb.tmp[1], bb.curUser.String(), member)
	bb.queued += 2
}

func (bb *boardBuilder) maybeFlush(ctx context.Context) error {
	if bb.queued < builderFlushEvery {
		return nil
	}
	return bb.flush(ctx)
}

func (bb *boardBuilder) flush(ctx context.Context) error {
	if bb.queued == 0 {
		return nil
	}
	for _, k := range bb.tmp {
		bb.pipe.Expire(ctx, k, builderTempTTL)
	}
	_, err := bb.pipe.Exec(ctx)
	bb.queued = 0
	if err != nil && !errors.Is(err, goredis.Nil) {
		return fmt.Errorf("builder flush: %w", err)
	}
	return nil
}

func (bb *boardBuilder) Commit(ctx context.Context) error {
	bb.emitUser(ctx)
	bb.curUser = uuid.Nil
	if err := bb.flush(ctx); err != nil {
		return err
	}
	_, err := bb.rdb.TxPipelined(ctx, func(p goredis.Pipeliner) error {
		if bb.rows == 0 {
			p.Del(ctx, bb.live[:]...)
			return nil
		}
		n := 2
		if bb.board.Scope == domain.ScopeGlobal {
			n = 3
		} else {
			p.Del(ctx, bb.live[2])
		}
		for i := 0; i < n; i++ {
			p.Rename(ctx, bb.tmp[i], bb.live[i])
			if bb.expireAt.IsZero() {
				p.Persist(ctx, bb.live[i])
			} else {
				p.PExpireAt(ctx, bb.live[i], bb.expireAt)
			}
		}
		return nil
	})
	if err != nil {
		bb.Abort(ctx)
		return fmt.Errorf("builder commit %s: %w", bb.board, err)
	}
	return nil
}

func (bb *boardBuilder) Abort(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = bb.rdb.Del(ctx, bb.tmp[:]...).Err()
}

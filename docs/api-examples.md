# API Examples

The full contract is in [`api/openapi.yaml`](../api/openapi.yaml). These are
copy-paste `curl` flows against the compose stack. Every response shown is
abbreviated.

```bash
API=http://localhost:8080/api/v1
```

## Register, log in, refresh

```bash
curl -s $API/auth/register -H 'Content-Type: application/json' \
  -d '{"email":"ada@example.com","username":"ada","password":"correct horse battery staple","display_name":"Ada"}'
# 201 {"user":{...,"role":"USER"},"token_type":"Bearer","access_token":"eyJ...","expires_in":900,
#      "refresh_token":"x5Y...","refresh_expires_at":"..."}

TOKEN=$(curl -s $API/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"ada@example.com","password":"correct horse battery staple"}' | jq -r .access_token)

curl -s $API/auth/refresh -H 'Content-Type: application/json' -d '{"refresh_token":"x5Y..."}'
# 200 with a NEW refresh token. Reusing the old one revokes the whole session (401).
```

## Submit a score (idempotent)

```bash
GAME=$(curl -s $API/games | jq -r '.items[0].id')
KEY=$(uuidgen)
curl -s $API/games/$GAME/scores -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" -d '{"score": 4200}'
# 201 {"submission":{"id":"...","score":4200,...},
#      "stats":{"leaderboard_value":4200,"best_score":4200,"submission_count":1,...},
#      "leaderboard":{"status":"applied","rank":3,"total":49,"percentile":95.92},"replayed":false}

# Same key + same body: 200, header Idempotent-Replayed: true, same submission id.
# Same key + different body: 422 {"error":{"code":"idempotency_key_reused",...}}
```

## Leaderboards

```bash
curl -s "$API/leaderboards/global?limit=10&offset=0"
# {"board":{"scope":"global","period":"all","period_key":"all"},"source":"live","total":58,
#  "next_offset":10,"entries":[{"rank":1,"user_id":"...","username":"player16","score":36526,...}]}

curl -s "$API/leaderboards/games/$GAME?period=weekly&date=2026-12-14"   # any day inside the week
curl -s "$API/leaderboards/daily?game_id=$GAME"                          # today's board for a game
curl -s "$API/leaderboards/monthly?date=2026-11-15"                      # closed month: "source":"archive" once live keys expire

curl -s "$API/leaderboards/games/$GAME/around-me?radius=2" -H "Authorization: Bearer $TOKEN"
# {"rank":3,"score":4200,"percentile":95.92,"total":49,"neighbors":[ranks 1..5]}

curl -s $API/leaderboards/me -H "Authorization: Bearer $TOKEN"           # global + every game played
curl -s "$API/leaderboards/me/history?game_id=$GAME&from=2026-12-01&to=2026-12-31" -H "Authorization: Bearer $TOKEN"

curl -N $API/leaderboards/games/$GAME/stream                              # Server-Sent Events
# event: leaderboard
# data: {"board":{...},"total":49,"entries":[...top 10...]}
```

## Admin

```bash
ADMIN=$(curl -s $API/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"admin@scoresync.local","password":"<seed output>"}' | jq -r .access_token)

curl -s $API/games -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"slug":"speed-run","name":"Speed Run","scoring_strategy":"best","max_score":100000,"global_weight":100}'

# Lower-is-better (e.g. a time in milliseconds): the fastest run ranks first.
curl -s $API/games -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"slug":"time-trial","name":"Time Trial","sort_order":"asc","max_score":600000}'

curl -s -X PATCH $API/games/$GAME -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"status":"inactive"}'                                             # stop accepting scores

curl -s "$API/reports/top-players?period=weekly&date=2026-12-14&limit=20" -H "Authorization: Bearer $ADMIN"
# {"period_key":"2026-W51","rows":[{"rank":1,"username":"...","score":..,"games_played":3,
#   "submissions":9,"previous_rank":4,"rank_change":3}, ...]}

curl -s "$API/reports/export/csv?from=2026-12-01&to=2026-12-14" -H "Authorization: Bearer $ADMIN" -o top.csv

curl -s -X PATCH $API/admin/users/<user-id> -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' -d '{"status":"suspended"}'
curl -s -X POST $API/admin/leaderboards/rebuild -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' -d '{"scope":"all"}'                # 202 {"status":"queued"}
curl -s "$API/admin/outbox?status=dead" -H "Authorization: Bearer $ADMIN"
```

## Competitions

```bash
# A two-hour cup on one game. Windows may also lie in the past: entries are
# backfilled from submission history.
CUP=$(curl -s $API/competitions -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d "{\"game_id\":\"$GAME\",\"slug\":\"evening-cup\",\"name\":\"Evening Cup\",
       \"starts_at\":\"2026-12-14T18:00:00Z\",\"ends_at\":\"2026-12-14T20:00:00Z\"}" | jq -r .id)

curl -s "$API/competitions?state=live"                       # scheduled | live | ended
curl -s "$API/leaderboards/competitions/$CUP?limit=10"         # live; "source":"archive" long after it ends
curl -s "$API/leaderboards/competitions/$CUP/around-me" -H "Authorization: Bearer $TOKEN"
curl -N  $API/leaderboards/competitions/$CUP/stream            # SSE

# Submissions inside the window count automatically; the response lists them:
#   "competitions":[{"id":"...","slug":"evening-cup","name":"Evening Cup","ends_at":"..."}]

curl -s -X PATCH $API/competitions/$CUP -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"ends_at":"2026-12-14T21:00:00Z"}'                      # entries recomputed, board rebuilt
curl -s "$API/reports/competitions/$CUP/top-players" -H "Authorization: Bearer $ADMIN"
curl -s "$API/reports/export/csv?competition_id=$CUP" -H "Authorization: Bearer $ADMIN" -o cup.csv
```

## Interactive docs

Open `http://localhost:8080/docs` for Swagger UI. Use **Authorize** with an
`access_token` from `/auth/login` to try authenticated endpoints.

## Error format

Every error uses one envelope:

```json
{"error":{"code":"validation_failed","message":"request validation failed",
  "details":[{"field":"score","message":"must be an integer"}],"request_id":"2f9c..."}}
```

| Status | Codes |
|---|---|
| 400 | `invalid_request` (malformed JSON, unknown fields) |
| 401 | `unauthorized`, `invalid_credentials` |
| 403 | `forbidden`, `account_suspended` |
| 404 | `not_found` |
| 409 | `conflict`, `game_inactive` |
| 413 | `payload_too_large` |
| 422 | `validation_failed`, `idempotency_key_reused` |
| 429 | `rate_limited` (with `Retry-After`) |
| 503 | `service_unavailable`, `overloaded`, `stream_capacity` |

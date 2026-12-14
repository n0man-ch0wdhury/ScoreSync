# syntax=docker/dockerfile:1.7

# ---- Build stage -------------------------------------------------------------
ARG GO_VERSION=1.26.8
FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src

# Dependencies first: this layer is cached until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
ARG VERSION=dev
# Static, stripped, reproducible binary (no cgo, trimmed paths).
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/scoresync ./cmd/scoresync

# ---- Runtime stage ---------------------------------------------------------------
# Distroless static: no shell, no package manager, CA certificates included,
# runs as the unprivileged "nonroot" user (uid 65532). Health checks use the
# binary's own `healthcheck` subcommand; time zones are embedded in the binary.
FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.title="scoresync" \
      org.opencontainers.image.description="Real-time leaderboard platform (API, worker, migrations)" \
      org.opencontainers.image.licenses="MIT"
COPY --from=build /out/scoresync /usr/local/bin/scoresync
USER nonroot:nonroot
EXPOSE 8080 9090 9091
ENTRYPOINT ["/usr/local/bin/scoresync"]
CMD ["api"]

// Package http is the REST delivery layer: routing, request decoding and
// validation, DTO mapping, error rendering and the SSE hub.
package http

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/delivery/http/middleware"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// errorBody is the single error envelope used by every endpoint.
type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code      string              `json:"code"`
	Message   string              `json:"message"`
	Details   []domain.FieldError `json:"details,omitempty"`
	RequestID string              `json:"request_id,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	_ = json.NewEncoder(w).Encode(v) // a client disconnect is not actionable
}

// writeError renders an error envelope (also used by middleware).
func writeError(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: msg, RequestID: middleware.RequestID(r.Context())}})
}

var statusByCode = map[domain.ErrorCode]int{
	domain.CodeValidation:         http.StatusUnprocessableEntity,
	domain.CodeNotFound:           http.StatusNotFound,
	domain.CodeConflict:           http.StatusConflict,
	domain.CodeUnauthorized:       http.StatusUnauthorized,
	domain.CodeInvalidCredentials: http.StatusUnauthorized,
	domain.CodeForbidden:          http.StatusForbidden,
	domain.CodeAccountSuspended:   http.StatusForbidden,
	domain.CodeRateLimited:        http.StatusTooManyRequests,
	domain.CodeGameInactive:       http.StatusConflict,
	domain.CodeIdempotencyReuse:   http.StatusUnprocessableEntity,
	domain.CodeUnavailable:        http.StatusServiceUnavailable,
}

// handlerError maps an error to a response. Domain errors carry their own
// client-safe message; anything else is logged with context and rendered as
// a generic 500 so internals never leak.
func (s *Server) handlerError(w http.ResponseWriter, r *http.Request, err error) {
	var de *domain.Error
	if errors.As(err, &de) {
		status, ok := statusByCode[de.Code]
		if !ok {
			status = http.StatusInternalServerError
		}
		if de.RetryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(de.RetryAfter.Seconds()+0.999)))
		}
		if status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
		if status >= 500 {
			s.log.ErrorContext(r.Context(), "request failed", "code", de.Code, "error", err)
		}
		writeJSON(w, status, errorBody{Error: errorDetail{
			Code: string(de.Code), Message: de.Message, Details: de.Fields, RequestID: middleware.RequestID(r.Context()),
		}})
		return
	}
	if r.Context().Err() != nil {
		s.log.WarnContext(r.Context(), "request cancelled or timed out", "error", err)
		writeError(w, r, http.StatusServiceUnavailable, "timeout", "request timed out")
		return
	}
	s.log.ErrorContext(r.Context(), "unhandled error", "error", err)
	writeError(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
}

// decodeJSON strictly decodes a single JSON object body: correct media type,
// size-limited (BodyLimit middleware), unknown fields rejected (no silent
// mass assignment), no trailing data.
func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mt != "application/json" {
		writeError(w, r, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
		case errors.Is(err, io.EOF):
			writeError(w, r, http.StatusBadRequest, "invalid_request", "request body is required")
		default:
			writeError(w, r, http.StatusBadRequest, "invalid_request", "malformed JSON: "+sanitizeDecodeErr(err))
		}
		return false
	}
	if dec.More() {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "request body must contain a single JSON object")
		return false
	}
	return true
}

// sanitizeDecodeErr keeps decoder messages useful but bounded.
func sanitizeDecodeErr(err error) string {
	msg := strings.TrimPrefix(err.Error(), "json: ")
	if len(msg) > 200 {
		msg = msg[:200]
	}
	return msg
}

// --- Parameter helpers ----------------------------------------------------------

func pathUUID(r *http.Request, name string) (uuid.UUID, error) {
	id, err := uuid.Parse(chi.URLParam(r, name))
	if err != nil {
		return uuid.Nil, domain.ErrValidation(domain.FieldError{Field: name, Message: "must be a UUID"})
	}
	return id, nil
}

func queryUUID(r *http.Request, name string) (uuid.UUID, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return uuid.Nil, nil
	}
	id, err := uuid.Parse(v)
	if err != nil {
		return uuid.Nil, domain.ErrValidation(domain.FieldError{Field: name, Message: "must be a UUID"})
	}
	return id, nil
}

func queryInt(r *http.Request, name string, def, lo, hi int64) (int64, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < lo || n > hi {
		return 0, domain.ErrValidation(domain.FieldError{Field: name, Message: "must be an integer between " +
			strconv.FormatInt(lo, 10) + " and " + strconv.FormatInt(hi, 10)})
	}
	return n, nil
}

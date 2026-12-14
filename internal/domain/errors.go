// Package domain holds ScoreSync's entities, value objects and pure business
// rules. It performs no I/O and depends only on the standard library and
// google/uuid.
package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrorCode is a stable, machine-readable error identifier exposed by the API.
type ErrorCode string

const (
	CodeValidation         ErrorCode = "validation_failed"
	CodeNotFound           ErrorCode = "not_found"
	CodeConflict           ErrorCode = "conflict"
	CodeUnauthorized       ErrorCode = "unauthorized"
	CodeForbidden          ErrorCode = "forbidden"
	CodeInvalidCredentials ErrorCode = "invalid_credentials" //nolint:gosec // G101: an error code, not a credential
	CodeAccountSuspended   ErrorCode = "account_suspended"
	CodeRateLimited        ErrorCode = "rate_limited"
	CodeGameInactive       ErrorCode = "game_inactive"
	CodeIdempotencyReuse   ErrorCode = "idempotency_key_reused"
	CodeUnavailable        ErrorCode = "service_unavailable"
)

// FieldError describes one invalid input field.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// Error is the single error type that crosses the application boundary.
// Anything that is not a *Error is treated as an internal error and never
// exposed to clients verbatim.
type Error struct {
	Code       ErrorCode
	Message    string
	Fields     []FieldError
	RetryAfter time.Duration
	Err        error
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(string(e.Code))
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	for _, f := range e.Fields {
		fmt.Fprintf(&b, " [%s: %s]", f.Field, f.Message)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

func (e *Error) Unwrap() error { return e.Err }

// NewError builds a domain error.
func NewError(code ErrorCode, msg string) *Error { return &Error{Code: code, Message: msg} }

// ErrNotFound reports a missing resource.
func ErrNotFound(resource string) *Error {
	return &Error{Code: CodeNotFound, Message: resource + " not found"}
}

// ErrConflict reports a uniqueness or state conflict on a field.
func ErrConflict(field, msg string) *Error {
	e := &Error{Code: CodeConflict, Message: msg}
	if field != "" {
		e.Fields = []FieldError{{Field: field, Message: msg}}
	}
	return e
}

// ErrForbidden reports an authorization failure.
func ErrForbidden(msg string) *Error { return &Error{Code: CodeForbidden, Message: msg} }

// ErrUnauthorized reports an authentication failure.
func ErrUnauthorized(msg string) *Error { return &Error{Code: CodeUnauthorized, Message: msg} }

// ErrRateLimited reports throttling with a retry hint.
func ErrRateLimited(retryAfter time.Duration) *Error {
	return &Error{Code: CodeRateLimited, Message: "too many requests", RetryAfter: retryAfter}
}

// ErrValidation builds a validation error from field errors.
func ErrValidation(fields ...FieldError) *Error {
	return &Error{Code: CodeValidation, Message: "request validation failed", Fields: fields}
}

// CodeOf returns the ErrorCode of err, or "" if err is not a domain error.
func CodeOf(err error) ErrorCode {
	var de *Error
	if errors.As(err, &de) {
		return de.Code
	}
	return ""
}

// IsCode reports whether err is a domain error with the given code.
func IsCode(err error, code ErrorCode) bool { return CodeOf(err) == code }

// Validator accumulates field errors so a client receives every problem at once.
type Validator struct {
	fields []FieldError
}

// Check records msg for field when ok is false.
func (v *Validator) Check(ok bool, field, msg string) {
	if !ok {
		v.fields = append(v.fields, FieldError{Field: field, Message: msg})
	}
}

// Add records an error returned by a field validation function. Domain
// validation errors are flattened; other errors are attributed to field.
func (v *Validator) Add(field string, err error) {
	if err == nil {
		return
	}
	var de *Error
	if errors.As(err, &de) && de.Code == CodeValidation && len(de.Fields) > 0 {
		v.fields = append(v.fields, de.Fields...)
		return
	}
	v.fields = append(v.fields, FieldError{Field: field, Message: err.Error()})
}

// Err returns a validation error, or nil when no field failed.
func (v *Validator) Err() error {
	if len(v.fields) == 0 {
		return nil
	}
	return ErrValidation(v.fields...)
}

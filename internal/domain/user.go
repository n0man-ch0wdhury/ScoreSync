package domain

import (
	"net/mail"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Role is a coarse RBAC role.
type Role string

const (
	RoleUser  Role = "USER"
	RoleAdmin Role = "ADMIN"
)

// Valid reports whether r is a known role.
func (r Role) Valid() bool { return r == RoleUser || r == RoleAdmin }

// UserStatus is the account lifecycle state.
type UserStatus string

const (
	UserActive    UserStatus = "active"
	UserSuspended UserStatus = "suspended"
)

// Valid reports whether s is a known status.
func (s UserStatus) Valid() bool { return s == UserActive || s == UserSuspended }

// User is a registered player or administrator.
type User struct {
	ID                uuid.UUID
	Email             string
	Username          string
	DisplayName       string
	PasswordHash      string
	Role              Role
	Status            UserStatus
	PasswordChangedAt time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// IsActive reports whether the account may authenticate and submit scores.
func (u *User) IsActive() bool { return u.Status == UserActive }

// PublicName is what leaderboards show: display name, falling back to username.
func (u *User) PublicName() string {
	if u.DisplayName != "" {
		return u.DisplayName
	}
	return u.Username
}

// UserSummary is the minimal public identity used to decorate leaderboard rows.
type UserSummary struct {
	ID          uuid.UUID
	Username    string
	DisplayName string
}

const (
	MinPasswordLen    = 12
	MaxPasswordLen    = 128
	MinUsernameLen    = 3
	MaxUsernameLen    = 32
	MaxDisplayNameLen = 64
	MaxEmailLen       = 254
)

// NormalizeEmail trims and lower-cases an address. Storage is citext, so this
// only keeps the canonical spelling consistent.
func NormalizeEmail(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

// ValidateEmail accepts a bare RFC 5322 addr-spec with a dotted domain.
func ValidateEmail(email string) error {
	if email == "" {
		return ErrValidation(FieldError{"email", "is required"})
	}
	if len(email) > MaxEmailLen {
		return ErrValidation(FieldError{"email", "must be at most 254 characters"})
	}
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email || addr.Name != "" {
		return ErrValidation(FieldError{"email", "must be a valid email address"})
	}
	at := strings.LastIndexByte(email, '@')
	if at < 1 || !strings.Contains(email[at+1:], ".") {
		return ErrValidation(FieldError{"email", "must be a valid email address"})
	}
	return nil
}

// ValidateUsername allows 3–32 ASCII letters, digits, '_' and '-'.
// Restricting to ASCII avoids homoglyph impersonation on public leaderboards.
func ValidateUsername(username string) error {
	n := len(username)
	if n < MinUsernameLen || n > MaxUsernameLen {
		return ErrValidation(FieldError{"username", "must be 3-32 characters"})
	}
	for i := 0; i < n; i++ {
		c := username[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-'
		if !ok {
			return ErrValidation(FieldError{"username", "may contain only letters, digits, '_' and '-'"})
		}
	}
	return nil
}

// ValidateDisplayName allows up to 64 printable runes; empty means "use username".
func ValidateDisplayName(name string) error {
	if !utf8.ValidString(name) {
		return ErrValidation(FieldError{"display_name", "must be valid UTF-8"})
	}
	if utf8.RuneCountInString(name) > MaxDisplayNameLen {
		return ErrValidation(FieldError{"display_name", "must be at most 64 characters"})
	}
	if strings.TrimSpace(name) != name {
		return ErrValidation(FieldError{"display_name", "must not start or end with whitespace"})
	}
	for _, r := range name {
		if !unicode.IsPrint(r) {
			return ErrValidation(FieldError{"display_name", "must contain only printable characters"})
		}
	}
	return nil
}

// ValidatePassword follows NIST SP 800-63B: length over composition rules.
// The upper bound caps hashing cost per request.
func ValidatePassword(password string, field string) error {
	if field == "" {
		field = "password"
	}
	if !utf8.ValidString(password) {
		return ErrValidation(FieldError{field, "must be valid UTF-8"})
	}
	n := utf8.RuneCountInString(password)
	if n < MinPasswordLen {
		return ErrValidation(FieldError{field, "must be at least 12 characters"})
	}
	if n > MaxPasswordLen {
		return ErrValidation(FieldError{field, "must be at most 128 characters"})
	}
	if strings.TrimSpace(password) == "" {
		return ErrValidation(FieldError{field, "must not be blank"})
	}
	return nil
}

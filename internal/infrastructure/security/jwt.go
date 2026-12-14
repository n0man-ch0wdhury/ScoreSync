package security

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/application"
	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// accessClaims is the JWT payload. Only what authorization needs is included;
// profile data is fetched from the API, never trusted from tokens.
type accessClaims struct {
	jwt.RegisteredClaims
	Role      string `json:"role"`
	SessionID string `json:"sid"`
}

// JWTIssuer issues and verifies HS256 access tokens.
type JWTIssuer struct {
	secret   []byte
	issuer   string
	audience string
	ttl      time.Duration
	now      func() time.Time
	parser   *jwt.Parser
}

// NewJWTIssuer requires a secret of at least 32 bytes.
func NewJWTIssuer(secret []byte, issuer, audience string, ttl time.Duration, now func() time.Time) (*JWTIssuer, error) {
	if len(secret) < 32 {
		return nil, errors.New("jwt secret must be at least 32 bytes")
	}
	if now == nil {
		now = time.Now
	}
	return &JWTIssuer{
		secret: secret, issuer: issuer, audience: audience, ttl: ttl, now: now,
		parser: jwt.NewParser(
			jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), // pins alg: no "none", no alg confusion
			jwt.WithIssuer(issuer),
			jwt.WithAudience(audience),
			jwt.WithExpirationRequired(),
			jwt.WithIssuedAt(),
			jwt.WithLeeway(30*time.Second),
			jwt.WithTimeFunc(now),
		),
	}, nil
}

// Issue creates an access token for a session.
func (j *JWTIssuer) Issue(userID uuid.UUID, role domain.Role, sessionID uuid.UUID) (string, time.Time, error) {
	now := j.now().UTC()
	exp := now.Add(j.ttl)
	claims := accessClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    j.issuer,
			Subject:   userID.String(),
			Audience:  jwt.ClaimStrings{j.audience},
			ExpiresAt: jwt.NewNumericDate(exp),
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ID:        uuid.NewString(),
		},
		Role:      string(role),
		SessionID: sessionID.String(),
	}
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(j.secret)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign token: %w", err)
	}
	return tok, exp, nil
}

// Parse verifies signature, algorithm, issuer, audience and expiry.
func (j *JWTIssuer) Parse(token string) (*application.AccessClaims, error) {
	var c accessClaims
	if _, err := j.parser.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return j.secret, nil }); err != nil {
		return nil, err
	}
	uid, err := uuid.Parse(c.Subject)
	if err != nil {
		return nil, errors.New("invalid subject")
	}
	sid, err := uuid.Parse(c.SessionID)
	if err != nil {
		return nil, errors.New("invalid session id")
	}
	role := domain.Role(c.Role)
	if !role.Valid() {
		return nil, errors.New("invalid role")
	}
	return &application.AccessClaims{
		UserID: uid, Role: role, SessionID: sid, TokenID: c.ID, ExpiresAt: c.ExpiresAt.Time,
	}, nil
}

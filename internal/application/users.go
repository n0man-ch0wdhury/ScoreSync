package application

import (
	"context"
	"strings"

	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// UserService covers self-service profile management and public profiles.
type UserService struct {
	users  UserRepository
	scores ScoreRepository
}

func NewUserService(users UserRepository, scores ScoreRepository) *UserService {
	return &UserService{users: users, scores: scores}
}

// Me returns the caller's account.
func (s *UserService) Me(ctx context.Context, p *Principal) (*domain.User, error) {
	return s.users.GetByID(ctx, p.UserID)
}

// UpdateProfileInput lists the only self-editable fields. Role, status and
// email are intentionally absent (no mass assignment).
type UpdateProfileInput struct {
	Username    *string
	DisplayName *string
}

// UpdateMe edits the caller's profile.
func (s *UserService) UpdateMe(ctx context.Context, p *Principal, in UpdateProfileInput) (*domain.User, error) {
	var v domain.Validator
	v.Check(in.Username != nil || in.DisplayName != nil, "body", "at least one field must be provided")
	if in.Username != nil {
		u := strings.TrimSpace(*in.Username)
		in.Username = &u
		v.Add("username", domain.ValidateUsername(u))
	}
	if in.DisplayName != nil {
		v.Add("display_name", domain.ValidateDisplayName(*in.DisplayName))
	}
	if err := v.Err(); err != nil {
		return nil, err
	}
	return s.users.UpdateProfile(ctx, p.UserID, in.Username, in.DisplayName)
}

// PublicProfile is what anyone may see about a player.
type PublicProfile struct {
	User        *domain.User
	GamesPlayed int
}

// Profile returns a public profile. Suspended accounts are hidden.
func (s *UserService) Profile(ctx context.Context, id uuid.UUID) (*PublicProfile, error) {
	u, err := s.users.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if !u.IsActive() {
		return nil, domain.ErrNotFound("user")
	}
	games, err := s.scores.UserGames(ctx, id)
	if err != nil {
		return nil, err
	}
	return &PublicProfile{User: u, GamesPlayed: len(games)}, nil
}

// MyGames lists the games the caller has played with all-time stats.
func (s *UserService) MyGames(ctx context.Context, p *Principal) ([]UserGame, error) {
	return s.scores.UserGames(ctx, p.UserID)
}

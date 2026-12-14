package domain

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestValidateEmail(t *testing.T) {
	good := []string{"a@b.co", "player.one+tag@example.com"}
	bad := []string{"", "no-at", "a@b", "Name <a@b.co>", "a@b.co ", strings.Repeat("a", 250) + "@b.co"}
	for _, e := range good {
		if err := ValidateEmail(e); err != nil {
			t.Errorf("%q rejected: %v", e, err)
		}
	}
	for _, e := range bad {
		if err := ValidateEmail(e); err == nil {
			t.Errorf("%q accepted", e)
		}
	}
}

func TestValidateUsername(t *testing.T) {
	for _, u := range []string{"abc", "Player_1", "a-b-c", strings.Repeat("x", 32)} {
		if err := ValidateUsername(u); err != nil {
			t.Errorf("%q rejected: %v", u, err)
		}
	}
	// Cyrillic 'а' is a homoglyph of Latin 'a' and must be rejected.
	for _, u := range []string{"ab", strings.Repeat("x", 33), "has space", "аdmin", "semi;colon"} {
		if err := ValidateUsername(u); err == nil {
			t.Errorf("%q accepted", u)
		}
	}
}

func TestValidatePassword(t *testing.T) {
	if err := ValidatePassword("correct horse battery", ""); err != nil {
		t.Fatalf("valid passphrase rejected: %v", err)
	}
	for _, p := range []string{"short", strings.Repeat("a", 129), "            ", "\xff\xfe invalid utf8"} {
		if err := ValidatePassword(p, ""); err == nil {
			t.Errorf("%q accepted", p)
		}
	}
}

func TestValidateDisplayName(t *testing.T) {
	if err := ValidateDisplayName("Ünïcødé Champion 🏆"); err != nil {
		t.Fatalf("unicode rejected: %v", err)
	}
	for _, d := range []string{" leading", "trailing ", "bell\a", strings.Repeat("é", 65)} {
		if err := ValidateDisplayName(d); err == nil {
			t.Errorf("%q accepted", d)
		}
	}
}

func TestGameValidateScore(t *testing.T) {
	g := &Game{MaxScore: 1000}
	for _, s := range []int64{0, 1, 1000} {
		if err := g.ValidateScore(s); err != nil {
			t.Errorf("score %d rejected: %v", s, err)
		}
	}
	for _, s := range []int64{-1, 1001} {
		if err := g.ValidateScore(s); !IsCode(err, CodeValidation) {
			t.Errorf("score %d: want validation error, got %v", s, err)
		}
	}
}

func TestNewGameInputCollectsAllErrors(t *testing.T) {
	w := 5000
	in := NewGameInput{Slug: "Bad Slug", Name: "", ScoringStrategy: "median", MaxScore: 0, GlobalWeight: &w}
	err := in.Validate()
	var de *Error
	if !asError(err, &de) || len(de.Fields) != 6 {
		t.Fatalf("expected 6 field errors (incl. missing sort_order), got %v", err)
	}
}

func TestGameUpdateRequiresAField(t *testing.T) {
	var u GameUpdate
	if err := u.Validate(); err == nil {
		t.Fatal("empty update accepted")
	}
	st := GameStatus("archived")
	u.Status = &st
	if err := u.Validate(); err == nil {
		t.Fatal("unknown status accepted")
	}
}

func TestValidateSlug(t *testing.T) {
	for _, s := range []string{"tetris", "space-race-2"} {
		if err := ValidateSlug(s); err != nil {
			t.Errorf("%q rejected", s)
		}
	}
	for _, s := range []string{"ab", "-lead", "trail-", "dou--ble", "UPPER", "under_score"} {
		if err := ValidateSlug(s); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
}

func TestIdempotencyKeyAndRequestHash(t *testing.T) {
	if err := ValidateIdempotencyKey(uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"", "has space", strings.Repeat("k", 129), "tab\tkey"} {
		if err := ValidateIdempotencyKey(k); err == nil {
			t.Errorf("%q accepted", k)
		}
	}
	g := uuid.New()
	a, b := SubmissionRequestHash(g, 10), SubmissionRequestHash(g, 10)
	if string(a) != string(b) {
		t.Fatal("hash must be deterministic")
	}
	if string(a) == string(SubmissionRequestHash(g, 11)) || string(a) == string(SubmissionRequestHash(uuid.New(), 10)) {
		t.Fatal("hash must change with payload")
	}
}

func asError(err error, target **Error) bool {
	return errors.As(err, target)
}

func TestSortOrderValidation(t *testing.T) {
	ok := NewGameInput{Slug: "speed-run", Name: "Speed Run", ScoringStrategy: StrategyBest, SortOrder: SortLowerFirst, MaxScore: 600_000}
	if err := ok.Validate(); err != nil {
		t.Fatalf("lower-is-better best game rejected: %v", err)
	}
	bad := ok
	bad.ScoringStrategy = StrategyCumulative
	if err := bad.Validate(); !IsCode(err, CodeValidation) {
		t.Fatal("lower-is-better cumulative game must be rejected")
	}
	bad = ok
	bad.SortOrder = "sideways"
	if err := bad.Validate(); !IsCode(err, CodeValidation) {
		t.Fatal("unknown sort order accepted")
	}
}

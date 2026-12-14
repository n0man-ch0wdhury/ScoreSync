package security

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/n0man-ch0wdhury/scoresync/internal/domain"
)

// Cheap parameters keep unit tests fast.
func testParams() ArgonParams {
	return ArgonParams{MemoryKiB: 8 * 1024, Iterations: 1, Parallelism: 1, SaltLen: 16, KeyLen: 32}
}

func TestArgon2HashAndVerify(t *testing.T) {
	h, err := NewArgon2Hasher(testParams(), 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	enc, err := h.Hash(ctx, "correct horse battery staple")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(enc, "$argon2id$v=19$m=8192,t=1,p=1$") {
		t.Fatalf("unexpected encoding %s", enc)
	}
	ok, rehash, err := h.Verify(ctx, "correct horse battery staple", enc)
	if err != nil || !ok || rehash {
		t.Fatalf("verify: ok=%v rehash=%v err=%v", ok, rehash, err)
	}
	ok, _, err = h.Verify(ctx, "wrong password entirely", enc)
	if err != nil || ok {
		t.Fatalf("wrong password accepted: %v %v", ok, err)
	}
	enc2, _ := h.Hash(ctx, "correct horse battery staple")
	if enc == enc2 {
		t.Fatal("salts must differ between hashes")
	}
}

func TestArgon2FlagsOutdatedParams(t *testing.T) {
	old, _ := NewArgon2Hasher(testParams(), 1, nil)
	enc, _ := old.Hash(context.Background(), "a long enough password")
	p := testParams()
	p.Iterations = 2
	cur, _ := NewArgon2Hasher(p, 1, nil)
	ok, rehash, err := cur.Verify(context.Background(), "a long enough password", enc)
	if err != nil || !ok || !rehash {
		t.Fatalf("old hash must verify and request rehash: ok=%v rehash=%v err=%v", ok, rehash, err)
	}
}

func TestArgon2RejectsMalformedAndHostileHashes(t *testing.T) {
	h, _ := NewArgon2Hasher(testParams(), 1, nil)
	for _, enc := range []string{
		"", "plain", "$argon2i$v=19$m=8192,t=1,p=1$c2FsdHNhbHQ$aGFzaGhhc2hoYXNoaGFzaA",
		"$argon2id$v=19$m=99999999,t=1,p=1$c2FsdHNhbHRzYWx0$aGFzaGhhc2hoYXNoaGFzaA", // ~95 GiB memory bomb
		"$argon2id$v=19$m=8192,t=1,p=1$!!!$aGFzaA",
	} {
		if _, _, err := h.Verify(context.Background(), "x", enc); err == nil {
			t.Errorf("accepted %q", enc)
		}
	}
}

func TestArgon2SemaphoreRespectsContext(t *testing.T) {
	h, _ := NewArgon2Hasher(testParams(), 1, nil)
	h.sem <- struct{}{} // occupy the only slot
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := h.Hash(ctx, "whatever password"); err == nil {
		t.Fatal("expected context error while queue is full")
	}
	<-h.sem
}

func TestArgon2ConcurrentUse(t *testing.T) {
	h, _ := NewArgon2Hasher(testParams(), 2, nil)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			pw := strings.Repeat("p", 12+i)
			enc, err := h.Hash(context.Background(), pw)
			if err != nil {
				t.Error(err)
				return
			}
			if ok, _, _ := h.Verify(context.Background(), pw, enc); !ok {
				t.Error("verify failed")
			}
		})
	}
	wg.Wait()
}

func newIssuer(t *testing.T, now func() time.Time) *JWTIssuer {
	t.Helper()
	j, err := NewJWTIssuer([]byte(strings.Repeat("k", 32)), "scoresync", "scoresync-api", 15*time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestJWTRoundTrip(t *testing.T) {
	j := newIssuer(t, nil)
	uid, sid := uuid.New(), uuid.New()
	tok, exp, err := j.Issue(uid, domain.RoleAdmin, sid)
	if err != nil {
		t.Fatal(err)
	}
	c, err := j.Parse(tok)
	if err != nil {
		t.Fatal(err)
	}
	if c.UserID != uid || c.SessionID != sid || c.Role != domain.RoleAdmin || !c.ExpiresAt.Equal(exp.Truncate(time.Second)) {
		t.Fatalf("claims mismatch: %+v", c)
	}
}

func TestJWTRejectsExpiredTokens(t *testing.T) {
	base := time.Now()
	clock := base
	j := newIssuer(t, func() time.Time { return clock })
	tok, _, _ := j.Issue(uuid.New(), domain.RoleUser, uuid.New())
	clock = base.Add(16 * time.Minute) // beyond TTL + 30s leeway
	if _, err := j.Parse(tok); err == nil {
		t.Fatal("expired token accepted")
	}
}

func TestJWTRejectsForgeries(t *testing.T) {
	j := newIssuer(t, nil)
	other, _ := NewJWTIssuer([]byte(strings.Repeat("x", 32)), "scoresync", "scoresync-api", time.Minute, nil)
	wrongAud, _ := NewJWTIssuer([]byte(strings.Repeat("k", 32)), "scoresync", "other-api", time.Minute, nil)

	forgedKey, _, _ := other.Issue(uuid.New(), domain.RoleAdmin, uuid.New())
	badAud, _, _ := wrongAud.Issue(uuid.New(), domain.RoleAdmin, uuid.New())

	claims := accessClaims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: uuid.NewString(), Issuer: "scoresync",
			Audience: jwt.ClaimStrings{"scoresync-api"}, ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
			IssuedAt: jwt.NewNumericDate(time.Now())},
		Role: "ADMIN", SessionID: uuid.NewString(),
	}
	noneTok, _ := jwt.NewWithClaims(jwt.SigningMethodNone, claims).SignedString(jwt.UnsafeAllowNoneSignatureType)
	hs512Tok, _ := jwt.NewWithClaims(jwt.SigningMethodHS512, claims).SignedString([]byte(strings.Repeat("k", 32)))

	for name, tok := range map[string]string{
		"wrong key": forgedKey, "wrong audience": badAud, "alg none": noneTok, "alg HS512": hs512Tok, "garbage": "a.b.c",
	} {
		if _, err := j.Parse(tok); err == nil {
			t.Errorf("%s: forged token accepted", name)
		}
	}
}

func TestJWTRequiresStrongSecret(t *testing.T) {
	if _, err := NewJWTIssuer([]byte("short"), "i", "a", time.Minute, nil); err == nil {
		t.Fatal("short secret accepted")
	}
}

func BenchmarkArgon2Production(b *testing.B) {
	h, _ := NewArgon2Hasher(DefaultArgonParams(), 1, nil)
	ctx := context.Background()
	for b.Loop() {
		if _, err := h.Hash(ctx, "benchmark password value"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkJWTParse(b *testing.B) {
	j, _ := NewJWTIssuer([]byte(strings.Repeat("k", 32)), "scoresync", "scoresync-api", 15*time.Minute, nil)
	tok, _, _ := j.Issue(uuid.New(), domain.RoleUser, uuid.New())
	b.ReportAllocs()
	for b.Loop() {
		if _, err := j.Parse(tok); err != nil {
			b.Fatal(err)
		}
	}
}

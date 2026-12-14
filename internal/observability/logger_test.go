package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestLoggerRedactsSensitiveKeysAndAddsRequestContext(t *testing.T) {
	var buf bytes.Buffer
	log := NewLogger(&buf, "info", "json")

	info := &RequestInfo{RequestID: "req-123"}
	info.SetUserID("user-9")
	ctx := WithRequestInfo(context.Background(), info)

	log.InfoContext(ctx, "login attempt",
		"password", "hunter2hunter2",
		"refresh_token", "abc.def",
		"Authorization", "Bearer xyz",
		"http.cookie", "session=1",
		"email_domain", "example.com",
	)

	out := buf.String()
	for _, leaked := range []string{"hunter2hunter2", "abc.def", "Bearer xyz", "session=1"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("secret %q leaked into log: %s", leaked, out)
		}
	}
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["request_id"] != "req-123" || rec["user_id"] != "user-9" {
		t.Fatalf("missing request context: %v", rec)
	}
	if rec["email_domain"] != "example.com" {
		t.Fatalf("non-sensitive key must survive: %v", rec)
	}
}

func TestIsSensitiveKey(t *testing.T) {
	for _, k := range []string{"password", "PASSWORD", "user.password", "jwt_secret", "x_refresh_token"} {
		if !IsSensitiveKey(k) {
			t.Errorf("%s should be sensitive", k)
		}
	}
	for _, k := range []string{"tokens_issued", "passwordless", "route", "status"} {
		if IsSensitiveKey(k) {
			t.Errorf("%s should not be sensitive", k)
		}
	}
}

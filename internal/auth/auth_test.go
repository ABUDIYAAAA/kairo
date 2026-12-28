package auth

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitOrLoadCredentialsRequiresPasswordAndHashesWithArgon2id(t *testing.T) {
	tempDir := t.TempDir()

	// 1. First boot with empty password must hard-fail
	if _, err := InitOrLoadCredentials(tempDir, "", ""); !errors.Is(err, ErrPasswordRequired) {
		t.Fatalf("expected ErrPasswordRequired when password is empty on first boot, got %v", err)
	}

	// 2. First boot with explicit password persists Argon2id hash (never plaintext)
	mgr, err := InitOrLoadCredentials(tempDir, "root", "super-secret-pass")
	if err != nil {
		t.Fatalf("InitOrLoadCredentials failed: %v", err)
	}
	if mgr.Username() != "root" {
		t.Fatalf("expected username root, got %q", mgr.Username())
	}

	authFile := filepath.Join(tempDir, AuthFileName)
	rawBytes, err := os.ReadFile(authFile)
	if err != nil {
		t.Fatalf("failed to read auth.json: %v", err)
	}
	rawStr := string(rawBytes)
	if strings.Contains(rawStr, "super-secret-pass") {
		t.Fatalf("auth.json must never store plaintext password")
	}
	if !strings.Contains(rawStr, "$argon2id$") {
		t.Fatalf("expected Argon2id hash in auth.json, got: %s", rawStr)
	}

	// 3. Reload ignores different env credentials and retains persisted Argon2id credentials
	mgr2, err := InitOrLoadCredentials(tempDir, "attacker", "wrong-pass")
	if err != nil {
		t.Fatalf("InitOrLoadCredentials reload failed: %v", err)
	}
	if !mgr2.Verify("root", "super-secret-pass") {
		t.Fatalf("expected persisted password to verify after reload")
	}
	if mgr2.Verify("attacker", "wrong-pass") {
		t.Fatalf("attacker credentials must not be accepted")
	}
}

func TestLegacyV1PlaintextAutoMigration(t *testing.T) {
	tempDir := t.TempDir()
	authFile := filepath.Join(tempDir, AuthFileName)
	legacy := `{"username":"legacy-admin","password":"old-plaintext-password","source":"configured"}`
	if err := os.WriteFile(authFile, []byte(legacy), 0600); err != nil {
		t.Fatalf("failed to write legacy auth.json: %v", err)
	}

	mgr, err := InitOrLoadCredentials(tempDir, "", "")
	if err != nil {
		t.Fatalf("failed to load & migrate legacy auth.json: %v", err)
	}
	if !mgr.Verify("legacy-admin", "old-plaintext-password") {
		t.Fatalf("migrated credentials failed to verify")
	}

	migrated, err := os.ReadFile(authFile)
	if err != nil {
		t.Fatalf("read migrated auth.json: %v", err)
	}
	if strings.Contains(string(migrated), "old-plaintext-password") {
		t.Fatalf("plaintext password still present after v1->v2 migration")
	}
	if !strings.Contains(string(migrated), "$argon2id$") {
		t.Fatalf("expected Argon2id hash after migration")
	}
}

func TestRBACPrefixACLsAndLiveRotation(t *testing.T) {
	tempDir := t.TempDir()
	mgr, err := InitOrLoadCredentials(tempDir, "admin", "init-pass")
	if err != nil {
		t.Fatalf("init: %v", err)
	}

	// Create readonly and readwrite prefix-scoped users
	if err := mgr.UpsertUser("reader", "read-pass", RoleReadOnly, []string{"app/"}); err != nil {
		t.Fatalf("UpsertUser reader: %v", err)
	}
	if err := mgr.UpsertUser("writer", "write-pass", RoleReadWrite, []string{"app/config/"}); err != nil {
		t.Fatalf("UpsertUser writer: %v", err)
	}

	uRead, ok := mgr.VerifyUser("reader", "read-pass")
	if !ok || !uRead.CanRead("app/foo") || uRead.CanRead("secret/foo") || uRead.CanWrite("app/foo") || uRead.CanAdmin() {
		t.Fatalf("unexpected reader permissions: %+v", uRead)
	}

	uWrite, ok := mgr.VerifyUser("writer", "write-pass")
	if !ok || !uWrite.CanWrite("app/config/db") || uWrite.CanWrite("app/other") || uWrite.CanAdmin() {
		t.Fatalf("unexpected writer permissions: %+v", uWrite)
	}

	// Live rotation invalidates old password immediately
	if err := mgr.RotatePassword("admin", "rotated-pass"); err != nil {
		t.Fatalf("RotatePassword: %v", err)
	}
	if mgr.Verify("admin", "init-pass") {
		t.Fatalf("old password must be rejected immediately after rotation")
	}
	if !mgr.Verify("admin", "rotated-pass") {
		t.Fatalf("rotated password must be accepted")
	}

	// Delete non-root user succeeds; deleting root admin fails
	if err := mgr.DeleteUser("admin"); !errors.Is(err, ErrCannotDeleteRoot) {
		t.Fatalf("expected ErrCannotDeleteRoot, got %v", err)
	}
	if err := mgr.DeleteUser("reader"); err != nil {
		t.Fatalf("DeleteUser reader: %v", err)
	}
	if mgr.Verify("reader", "read-pass") {
		t.Fatalf("deleted user must no longer authenticate")
	}
}

func TestAuthMiddlewareAndRateLimiting(t *testing.T) {
	mgr := NewStaticManager("admin", "secret")
	protectedHandler := mgr.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := UserFromContext(r.Context())
		if r.URL.Path != "/healthz" && (u == nil || u.Username != "admin") {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data":"success"}`))
	}))

	// 1. Health check bypasses auth
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	protectedHandler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected /healthz to bypass auth (200), got %d", rec1.Code)
	}

	// 2. Request without auth returns 401
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/get?key=test", nil)
	req2.RemoteAddr = "10.0.0.1:12345"
	protectedHandler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("expected unauthenticated request to return 401, got %d", rec2.Code)
	}
	if rec2.Header().Get("WWW-Authenticate") != `Basic realm="kairo"` {
		t.Fatalf("expected WWW-Authenticate header")
	}

	// 3. Valid auth succeeds and attaches user to context
	rec4 := httptest.NewRecorder()
	req4 := httptest.NewRequest(http.MethodGet, "/get?key=test", nil)
	req4.RemoteAddr = "10.0.0.2:12345"
	req4.SetBasicAuth("admin", "secret")
	protectedHandler.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusOK {
		t.Fatalf("expected valid auth to return 200, got %d", rec4.Code)
	}

	// 4. Exceeding 20 auth failures from an IP triggers 429 Too Many Requests
	for i := 0; i < defaultFailLimit; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/get?key=test", nil)
		req.RemoteAddr = "10.0.0.99:55555"
		req.SetBasicAuth("admin", "badpass")
		protectedHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d: expected 401, got %d", i+1, rec.Code)
		}
	}
	recBlocked := httptest.NewRecorder()
	reqBlocked := httptest.NewRequest(http.MethodGet, "/get?key=test", nil)
	reqBlocked.RemoteAddr = "10.0.0.99:55556"
	reqBlocked.SetBasicAuth("admin", "secret") // even valid creds blocked while rate-limited
	protectedHandler.ServeHTTP(recBlocked, reqBlocked)
	if recBlocked.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests after %d failures, got %d", defaultFailLimit, recBlocked.Code)
	}
}


func TestArgon2idSemaphoreSaturatedReturns429Immediately(t *testing.T) {
	mgr := NewStaticManager("admin", "secret")

	// Saturate all global Argon2id semaphore slots.
	for i := 0; i < cap(argonSem); i++ {
		argonSem <- struct{}{}
	}
	defer func() {
		for i := 0; i < cap(argonSem); i++ {
			<-argonSem
		}
	}()

	// Direct HashPassword and VerifyUserStrict (uncached) must fail immediately with ErrAuthSaturated.
	if _, err := HashPassword("pw"); !errors.Is(err, ErrAuthSaturated) {
		t.Fatalf("expected ErrAuthSaturated from HashPassword, got %v", err)
	}
	if _, err := mgr.VerifyUserStrict("admin", "wrong-uncached"); !errors.Is(err, ErrAuthSaturated) {
		t.Fatalf("expected ErrAuthSaturated from VerifyUserStrict, got %v", err)
	}

	// HTTP Middleware: uncached credentials hitting Argon2id must return 429 Too Many Requests immediately
	// without tripping IP rate-limiting.
	handler := mgr.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	mgr.clearCaches()
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	req.RemoteAddr = "10.0.0.99:54321"
	req.SetBasicAuth("admin", "secret")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests when Argon2id semaphore is saturated, got %d (%s)", rec.Code, rec.Body.String())
	}
	if mgr.IsRateLimited("10.0.0.99:54321") {
		t.Fatal("Argon2id saturation must not penalize client IP in failure rate limiter")
	}
}


func TestTrustedProxyPreventsProxyIPSelfLockoutAndBlocksSpoofing(t *testing.T) {
	mgr := NewStaticManager("admin", "secret")
	if err := mgr.SetTrustedProxies([]string{"10.0.0.10", "172.16.0.0/12"}); err != nil {
		t.Fatalf("SetTrustedProxies failed: %v", err)
	}

	handler := mgr.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// 1. Attacker (203.0.113.5) floods 25 bad auth attempts through trusted proxy 10.0.0.10.
	for i := 0; i < 25; i++ {
		req := httptest.NewRequest(http.MethodGet, "/status", nil)
		req.RemoteAddr = "10.0.0.10:40000"
		req.Header.Set("X-Forwarded-For", "203.0.113.5")
		req.SetBasicAuth("admin", "wrong")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	}

	// Attacker's real IP must now be 429 rate-limited.
	reqAttacker := httptest.NewRequest(http.MethodGet, "/status", nil)
	reqAttacker.RemoteAddr = "10.0.0.10:40001"
	reqAttacker.Header.Set("X-Forwarded-For", "203.0.113.5")
	reqAttacker.SetBasicAuth("admin", "secret")
	recAttacker := httptest.NewRecorder()
	handler.ServeHTTP(recAttacker, reqAttacker)
	if recAttacker.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for attacker behind proxy, got %d", recAttacker.Code)
	}

	// Legitimate user (198.51.100.7) behind the SAME trusted proxy 10.0.0.10 MUST still succeed!
	reqLegit := httptest.NewRequest(http.MethodGet, "/status", nil)
	reqLegit.RemoteAddr = "10.0.0.10:40002"
	reqLegit.Header.Set("X-Forwarded-For", "198.51.100.7")
	reqLegit.SetBasicAuth("admin", "secret")
	recLegit := httptest.NewRecorder()
	handler.ServeHTTP(recLegit, reqLegit)
	if recLegit.Code != http.StatusOK {
		t.Fatalf("proxy-IP self-lockout: expected 200 for legitimate user behind trusted proxy, got %d", recLegit.Code)
	}

	// 2. Untrusted direct client (192.0.2.9) cannot spoof X-Forwarded-For to bypass rate limiting.
	for i := 0; i < 25; i++ {
		req := httptest.NewRequest(http.MethodGet, "/status", nil)
		req.RemoteAddr = "192.0.2.9:50000"
		req.Header.Set("X-Forwarded-For", "1.2.3.4")
		req.SetBasicAuth("admin", "wrong")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	}
	reqSpoof := httptest.NewRequest(http.MethodGet, "/status", nil)
	reqSpoof.RemoteAddr = "192.0.2.9:50001"
	reqSpoof.Header.Set("X-Forwarded-For", "9.9.9.9")
	reqSpoof.SetBasicAuth("admin", "secret")
	recSpoof := httptest.NewRecorder()
	handler.ServeHTTP(recSpoof, reqSpoof)
	if recSpoof.Code != http.StatusTooManyRequests {
		t.Fatalf("untrusted client bypassed rate limiter via spoofed X-Forwarded-For: got %d", recSpoof.Code)
	}
}

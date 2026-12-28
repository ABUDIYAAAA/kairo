package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ABUDIYAAAA/kairo/internal/auth"
)

func TestAPI_DocsHasPinnedScalarSRI(t *testing.T) {
	h := NewHandler(nil, auth.NewStaticManager("admin", "pass"))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/docs", nil)
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /docs, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "@scalar/api-reference@1.25.66") ||
		!strings.Contains(body, `integrity="sha384-`) ||
		!strings.Contains(body, `crossorigin="anonymous"`) {
		t.Fatalf("expected pinned Scalar version + SRI + crossorigin in /docs, got: %s", body)
	}
}

func TestAPI_OversizedBodyReturns413(t *testing.T) {
	h := NewHandler(nil, auth.NewStaticManager("admin", "pass"))
	// Exceed 16 MB MaxBytesReader cap with a valid JSON prefix
	var buf bytes.Buffer
	buf.WriteString(`{"key":"k","value":"`)
	buf.Write(bytes.Repeat([]byte("a"), maxHTTPBodyBytes+1024))
	buf.WriteString(`"}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/put", &buf)
	req.SetBasicAuth("admin", "pass")
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestAPI_RBACAndAuthManagementEndpoints(t *testing.T) {
	mgr := auth.NewStaticManager("admin", "adminpass")
	if err := mgr.UpsertUser("reader", "readpass", auth.RoleReadOnly, []string{"app/"}); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(nil, mgr)

	// Readonly user blocked from /put (403)
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "/put", strings.NewReader(`{"key":"app/x","value":"1"}`))
	req1.SetBasicAuth("reader", "readpass")
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for readonly PUT, got %d", rec1.Code)
	}

	// Readonly user blocked from /auth/users (403)
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/auth/users", nil)
	req2.SetBasicAuth("reader", "readpass")
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for readonly GET /auth/users, got %d", rec2.Code)
	}

	// Admin can rotate password live via POST /auth/rotate
	rec3 := httptest.NewRecorder()
	req3 := httptest.NewRequest(http.MethodPost, "/auth/rotate", strings.NewReader(`{"username":"admin","new_password":"new-admin-pass"}`))
	req3.SetBasicAuth("admin", "adminpass")
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200 for POST /auth/rotate, got %d (%s)", rec3.Code, rec3.Body.String())
	}

	// Old password fails immediately; new password succeeds
	rec4 := httptest.NewRecorder()
	req4 := httptest.NewRequest(http.MethodGet, "/auth/users", nil)
	req4.SetBasicAuth("admin", "adminpass")
	h.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with old rotated password, got %d", rec4.Code)
	}

	rec5 := httptest.NewRecorder()
	req5 := httptest.NewRequest(http.MethodGet, "/auth/users", nil)
	req5.SetBasicAuth("admin", "new-admin-pass")
	h.ServeHTTP(rec5, req5)
	if rec5.Code != http.StatusOK {
		t.Fatalf("expected 200 with new rotated password, got %d", rec5.Code)
	}
}

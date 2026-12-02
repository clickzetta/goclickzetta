package goclickzetta

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// patServer records the last login request body and can serve different
// responses for PAT vs username/password logins.
type patServer struct {
	lastLoginBody map[string]string
}

func (s *patServer) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	switch {
	case r.URL.Path == string(GetTokenPath):
		json.Unmarshal(body, &s.lastLoginBody)
		w.Write([]byte(`{"data":{"token":"tok-from-pat"}}`))
	case r.URL.Path == string(SubmitJobRequestPath):
		w.Write([]byte(`{"status":{"state":"SUCCEED"}}`))
	default:
		http.NotFound(w, r)
	}
}

// PAT login sends {accessToken, instanceName} to loginSingle, not username/password.
func TestPAT_LoginRequestSendsAccessToken(t *testing.T) {
	s := &patServer{}
	srv := httptest.NewServer(http.HandlerFunc(s.handler))
	t.Cleanup(srv.Close)

	conn, err := buildClickzettaConn(context.Background(), Config{
		PAT:            "my-personal-access-token",
		Instance:       "myinstance",
		Workspace:      "ws",
		VirtualCluster: "vc",
		Schema:         "public",
		Service:        srv.URL,
		Protocol:       "http",
	})
	if err != nil {
		t.Fatalf("buildClickzettaConn: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	if s.lastLoginBody["accessToken"] != "my-personal-access-token" {
		t.Errorf("accessToken = %q, want %q", s.lastLoginBody["accessToken"], "my-personal-access-token")
	}
	if s.lastLoginBody["instanceName"] != "myinstance" {
		t.Errorf("instanceName = %q, want %q", s.lastLoginBody["instanceName"], "myinstance")
	}
	if s.lastLoginBody["username"] != "" || s.lastLoginBody["password"] != "" {
		t.Errorf("PAT login must not send username/password, got %v", s.lastLoginBody)
	}
}

// With a PAT, username and password are not required in the DSN.
func TestPAT_UsernameAndPasswordNotRequired(t *testing.T) {
	s := &patServer{}
	srv := httptest.NewServer(http.HandlerFunc(s.handler))
	t.Cleanup(srv.Close)

	_, err := buildClickzettaConn(context.Background(), Config{
		PAT:            "my-pat",
		Instance:       "myinstance",
		Workspace:      "ws",
		VirtualCluster: "vc",
		Schema:         "public",
		Service:        srv.URL,
		Protocol:       "http",
	})
	if err != nil {
		t.Errorf("expected no error without username/password, got: %v", err)
	}
}

// PAT can be supplied through the DSN as ?pat=...
func TestPAT_ParsedFromDSN(t *testing.T) {
	s := &patServer{}
	srv := httptest.NewServer(http.HandlerFunc(s.handler))
	t.Cleanup(srv.Close)

	dsn := "u:p@http(" + srv.URL[7:] + ")/public?virtualCluster=vc&workspace=ws&instance=inst&pat=dsn-pat"
	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if cfg.PAT != "dsn-pat" {
		t.Errorf("PAT = %q, want %q", cfg.PAT, "dsn-pat")
	}
}

// When a PAT token expires and is refreshed, the refresh uses accessToken (the
// PAT), not username/password.
func TestPAT_TokenRefreshUsesAccessToken(t *testing.T) {
	var loginBodies []map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case string(GetTokenPath):
			var b map[string]string
			body, _ := io.ReadAll(r.Body)
			json.Unmarshal(body, &b)
			loginBodies = append(loginBodies, b)
			w.Write([]byte(`{"data":{"token":"tok"}}`))
		case string(SubmitJobRequestPath):
			w.Write([]byte(`{"status":{"state":"SUCCEED"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	p := map[string]*string{}
	v := "50"
	p["token_expire_time_ms"] = &v
	conn, err := buildClickzettaConn(context.Background(), Config{
		PAT:            "my-pat",
		Instance:       "inst",
		Workspace:      "ws",
		VirtualCluster: "vc",
		Schema:         "public",
		Service:        srv.URL,
		Protocol:       "http",
		Params:         p,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	// Force expiry and trigger a refresh.
	time.Sleep(60 * time.Millisecond)
	if _, err := conn.execInternal(context.Background(), "select 1", nil); err != nil {
		t.Fatal(err)
	}

	if len(loginBodies) < 2 {
		t.Fatalf("logins = %d, want >= 2 (initial + refresh)", len(loginBodies))
	}
	for i, b := range loginBodies {
		if b["accessToken"] != "my-pat" {
			t.Errorf("login %d: accessToken = %q, want %q", i, b["accessToken"], "my-pat")
		}
		if b["username"] != "" || b["password"] != "" {
			t.Errorf("login %d: PAT refresh must not send username/password, got %v", i, b)
		}
	}
}

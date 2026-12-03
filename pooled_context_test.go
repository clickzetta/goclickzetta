package goclickzetta

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestPooledRequestContext(t *testing.T) {
	cases := []struct {
		name    string
		maxIdle int
		endA    string
		mode    string
	}{
		{"exec_new_connection", 0, "cancel", "exec"},
		{"exec_reuse_with_A_live", 1, "live", "exec"},
		{"exec_reuse_after_A_canceled", 1, "cancel", "exec"},
		{"exec_reuse_after_A_deadline", 1, "deadline", "exec"},
		{"query_reuse_after_A_canceled", 1, "cancel", "query"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logins, submits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case string(GetTokenPath):
					logins.Add(1)
					io.WriteString(w, `{"data":{"token":"test-token"}}`)
				case string(SubmitJobRequestPath):
					submits.Add(1)
					io.WriteString(w, `{"status":{"state":"SUCCEED"}}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			attempts := "1"
			db := sql.OpenDB(NewConnector(ClickzettaDriver{}, Config{
				Service: server.URL,
				Params:  map[string]*string{"sdk.query.max.retries": &attempts},
			}))
			defer db.Close()
			db.SetMaxOpenConns(1)
			db.SetMaxIdleConns(tc.maxIdle)

			timeoutA := 10 * time.Second
			if tc.endA == "deadline" {
				timeoutA = 100 * time.Millisecond
			}
			ctxA, cancelA := context.WithTimeout(context.Background(), timeoutA)
			defer cancelA()
			if _, err := db.ExecContext(ctxA, "SELECT 1"); err != nil {
				t.Fatalf("A failed: %v", err)
			}
			switch tc.endA {
			case "cancel":
				cancelA()
			case "deadline":
				<-ctxA.Done()
			}

			ctxB, cancelB := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelB()
			var errB error
			if tc.mode == "query" {
				var rows *sql.Rows
				rows, errB = db.QueryContext(ctxB, "SELECT 1")
				if rows != nil {
					rows.Close()
				}
			} else {
				_, errB = db.ExecContext(ctxB, "SELECT 1")
			}
			if errB != nil || ctxB.Err() != nil || submits.Load() != 2 {
				t.Fatalf("logins=%d submits=%d ctxA.Err()=%v ctxB.Err()=%v errB=%v",
					logins.Load(), submits.Load(), ctxA.Err(), ctxB.Err(), errB)
			}
		})
	}
}

// Verifies that canceling the Connect context does not break subsequent
// connection-scoped HTTP calls such as token refresh, cancelJob, or GateWayCall.
func TestConnDetachedFromConnectContext(t *testing.T) {
	var logins, cancels, gateways atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case string(GetTokenPath):
			logins.Add(1)
			io.WriteString(w, `{"data":{"token":"refreshed-token"}}`)
		case string(CancelJobPath):
			cancels.Add(1)
			io.WriteString(w, `{"status":"OK"}`)
		case string(GETWAYPATH):
			gateways.Add(1)
			io.WriteString(w, `{"status":{"code":"SUCCESS"},"message":"{}"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	connectCtx, cancelConnect := context.WithCancel(context.Background())
	refreshMs := "1"
	conn, err := buildClickzettaConn(connectCtx, Config{
		Service: server.URL,
		Params:  map[string]*string{"token_expire_time_ms": &refreshMs},
	})
	if err != nil {
		t.Fatalf("buildClickzettaConn failed: %v", err)
	}
	defer conn.Close()

	cancelConnect()
	time.Sleep(5 * time.Millisecond)

	if err := conn.cancelJob(jobId{ID: "job-1"}, conn.authHeaders(), cancelUserAgentByUser); err != nil {
		t.Fatalf("cancelJob after connectCtx canceled failed: %v", err)
	}
	if cancels.Load() != 1 {
		t.Fatalf("expected 1 cancel call, got %d", cancels.Load())
	}
	if logins.Load() < 2 {
		t.Fatalf("expected token refresh login after connectCtx canceled, got %d logins", logins.Load())
	}
	if _, _, err := GetHttpResponseMsgToJson(conn.authHeaders(), string(GETWAYPATH), conn, []byte(`{}`)); err != nil {
		t.Fatalf("GetHttpResponseMsgToJson after connectCtx canceled failed: %v", err)
	}
	if gateways.Load() != 1 {
		t.Fatalf("expected 1 gateway call, got %d", gateways.Load())
	}
}

// Verifies that buildClickzettaConn still respects a canceled connectCtx during login.
func TestBuildClickzettaConnHonorsConnectContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		io.WriteString(w, `{"data":{"token":"late-token"}}`)
	}))
	defer server.Close()

	connectCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	_, err := buildClickzettaConn(connectCtx, Config{Service: server.URL})
	if err == nil {
		t.Fatal("expected buildClickzettaConn to fail when connectCtx expires during login")
	}
}

// Verifies non-context Exec/Query/Prepare still work after the connect context ends.
func TestNonContextMethodsAfterConnectContextCanceled(t *testing.T) {
	var submits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case string(GetTokenPath):
			io.WriteString(w, `{"data":{"token":"test-token"}}`)
		case string(SubmitJobRequestPath):
			submits.Add(1)
			io.WriteString(w, `{"status":{"state":"SUCCEED"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	connectCtx, cancel := context.WithCancel(context.Background())
	attempts := "1"
	conn, err := buildClickzettaConn(connectCtx, Config{
		Service: server.URL,
		Params:  map[string]*string{"sdk.query.max.retries": &attempts},
	})
	if err != nil {
		t.Fatalf("buildClickzettaConn failed: %v", err)
	}
	defer conn.Close()

	cancel()

	if _, err := conn.Exec("SELECT 1", nil); err != nil {
		t.Fatalf("Exec after connectCtx canceled failed: %v", err)
	}
	if submits.Load() != 1 {
		t.Fatalf("expected 1 submit, got %d", submits.Load())
	}
}

// Verifies concurrent connection-pool reuse (including handoff when MaxIdleConns=0
// and MaxOpenConns is saturated) when every request cancels its own context on return.
func TestPooledRequestContextConcurrentAndHandoff(t *testing.T) {
	cases := []struct {
		name    string
		maxOpen int
		maxIdle int
		workers int
		rounds  int
	}{
		{"saturated_handoff_max_idle_0", 2, 0, 8, 5},
		{"pooled_reuse_max_idle_2", 2, 2, 8, 5},
		{"single_conn_contention", 1, 1, 6, 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var submits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case string(GetTokenPath):
					io.WriteString(w, `{"data":{"token":"test-token"}}`)
				case string(SubmitJobRequestPath):
					submits.Add(1)
					time.Sleep(5 * time.Millisecond)
					io.WriteString(w, `{"status":{"state":"SUCCEED"}}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			attempts := "1"
			db := sql.OpenDB(NewConnector(ClickzettaDriver{}, Config{
				Service: server.URL,
				Params:  map[string]*string{"sdk.query.max.retries": &attempts},
			}))
			defer db.Close()
			db.SetMaxOpenConns(tc.maxOpen)
			db.SetMaxIdleConns(tc.maxIdle)

			var wg sync.WaitGroup
			errCh := make(chan error, tc.workers*tc.rounds)
			for w := 0; w < tc.workers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for r := 0; r < tc.rounds; r++ {
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						if (workerID+r)%2 == 0 {
							_, err := db.ExecContext(ctx, "SELECT 1")
							cancel()
							if err != nil {
								errCh <- err
								return
							}
						} else {
							rows, err := db.QueryContext(ctx, "SELECT 1")
							if rows != nil {
								rows.Close()
							}
							cancel()
							if err != nil {
								errCh <- err
								return
							}
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent pooled request failed: %v", err)
			}
			want := int32(tc.workers * tc.rounds)
			if got := submits.Load(); got != want {
				t.Fatalf("submits = %d, want %d", got, want)
			}
		})
	}
}

// Mirrors the GORM batch-write pattern from the customer report: each batch uses
// its own timeout context with defer cancel() on a shared connection pool.
func TestGORMPooledContextReuse(t *testing.T) {
	for _, maxIdle := range []int{0, 1, 5} {
		t.Run("maxIdle_"+string(rune('0'+maxIdle)), func(t *testing.T) {
			var submits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case string(GetTokenPath):
					io.WriteString(w, `{"data":{"token":"test-token"}}`)
				case string(SubmitJobRequestPath):
					submits.Add(1)
					io.WriteString(w, `{"status":{"state":"SUCCEED"}}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			attempts := "1"
			sqlDB := sql.OpenDB(NewConnector(ClickzettaDriver{}, Config{
				Service: server.URL,
				Params:  map[string]*string{"sdk.query.max.retries": &attempts},
			}))
			defer sqlDB.Close()
			sqlDB.SetMaxOpenConns(6)
			sqlDB.SetMaxIdleConns(maxIdle)

			gormDB, err := gorm.Open(&Dialector{ClickZettaConfig: &ClickZettaConfig{
				Conn:                      sqlDB,
				SkipInitializeWithVersion: true,
			}}, &gorm.Config{
				DisableAutomaticPing: true,
			})
			if err != nil {
				t.Fatalf("gorm.Open failed: %v", err)
			}

			runBatch := func() error {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return gormDB.WithContext(ctx).Exec("SELECT 1").Error
			}

			for i := 0; i < 3; i++ {
				if err := runBatch(); err != nil {
					t.Fatalf("batch %d failed with maxIdle=%d: %v", i+1, maxIdle, err)
				}
			}
			if got := submits.Load(); got != 3 {
				t.Fatalf("batch submits = %d, want 3", got)
			}
		})
	}
}

// Live integration test against a real Lakehouse instance (requires CZ_TEST_DSN).
func TestE2EPooledRequestContextReuse(t *testing.T) {
	dsn := os.Getenv("CZ_TEST_DSN")
	if dsn == "" {
		t.Skip("CZ_TEST_DSN not set, skipping integration test")
	}
	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatalf("ParseDSN failed: %v", err)
	}

	db := sql.OpenDB(NewConnector(ClickzettaDriver{}, *cfg))
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// Request A opens the pooled connection, succeeds, and cancels its context.
	ctxA, cancelA := context.WithTimeout(context.Background(), 30*time.Second)
	var gotA int
	if err := db.QueryRowContext(ctxA, "SELECT 1").Scan(&gotA); err != nil {
		cancelA()
		t.Fatalf("request A failed: %v", err)
	}
	cancelA()
	if gotA != 1 {
		t.Fatalf("request A got %d, want 1", gotA)
	}

	// Request B reuses the same connection after ctxA is canceled.
	ctxB, cancelB := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelB()
	var gotB int
	if err := db.QueryRowContext(ctxB, "SELECT 2").Scan(&gotB); err != nil {
		t.Fatalf("request B failed after ctxA canceled: %v", err)
	}
	if gotB != 2 {
		t.Fatalf("request B got %d, want 2", gotB)
	}

	// Request C executes via ExecContext on the same pooled connection.
	ctxC, cancelC := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelC()
	if _, err := db.ExecContext(ctxC, "SELECT 3"); err != nil {
		t.Fatalf("request C ExecContext failed after ctxA canceled: %v", err)
	}

	stats := db.Stats()
	if stats.OpenConnections != 1 {
		t.Fatalf("expected 1 reused open connection, got %d", stats.OpenConnections)
	}
}

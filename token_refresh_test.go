package goclickzetta

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/clickzetta/goclickzetta/protos/bulkload/ingestion"
)

type refreshTestServer struct {
	mu           sync.Mutex
	logins       int
	failLogin    bool
	submitTokens []string
	gatewayToken [2]string
}

func (server *refreshTestServer) serveHTTP(response http.ResponseWriter, request *http.Request) {
	server.mu.Lock()
	defer server.mu.Unlock()
	requestToken := request.Header.Get("X-ClickZetta-Token")
	switch request.URL.Path {
	case string(GetTokenPath):
		server.logins++
		if server.failLogin {
			_, _ = io.WriteString(response, `{"message":"login unavailable"}`)
			return
		}
		_, _ = fmt.Fprintf(response, `{"data":{"token":"session-%d"}}`, server.logins)
	case string(SubmitJobRequestPath):
		server.submitTokens = append(server.submitTokens, requestToken)
		_, _ = io.WriteString(response, `{"status":{"state":"SUCCEED"}}`)
	case string(GETWAYPATH):
		var envelope ingestion.GatewayRequest
		var message ingestion.FinishBulkLoadStreamWriterRequest
		if json.NewDecoder(request.Body).Decode(&envelope) != nil || json.Unmarshal([]byte(envelope.Message), &message) != nil {
			http.Error(response, "invalid gateway request", http.StatusBadRequest)
			return
		}
		server.gatewayToken = [2]string{requestToken, message.GetAccount().GetToken()}
		_, _ = io.WriteString(response, `{"status":{"code":"SUCCESS"},"message":"{\"status\":{\"code\":\"SUCCESS\"}}"}`)
	default:
		http.NotFound(response, request)
	}
}

func newRefreshTestConn(t *testing.T, interval string) (*ClickzettaConn, *refreshTestServer) {
	t.Helper()
	server := &refreshTestServer{}
	httpServer := httptest.NewServer(http.HandlerFunc(server.serveHTTP))
	t.Cleanup(httpServer.Close)
	params := map[string]*string{}
	if interval != "" {
		params["token_expire_time_ms"] = &interval
	}
	connectCtx, cancelConnect := context.WithCancel(context.Background())
	defer cancelConnect()
	conn, err := buildClickzettaConn(connectCtx, Config{Service: httpServer.URL, Params: params})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, server
}

func TestTokenRefreshOnSQLSubmission(t *testing.T) {
	conn, server := newRefreshTestConn(t, "60000")
	if conn.tokenRefresh != time.Minute {
		t.Fatalf("refresh interval = %v, want 1 minute", conn.tokenRefresh)
	}
	exec := func() {
		t.Helper()
		if _, err := conn.ExecContext(context.Background(), "SELECT 1", nil); err != nil {
			t.Fatal(err)
		}
	}
	exec()
	conn.tokenAt = time.Now().Add(-2 * time.Minute)
	exec()
	exec()
	server.mu.Lock()
	defer server.mu.Unlock()
	if want := []string{"session-1", "session-2", "session-2"}; server.logins != 2 || !reflect.DeepEqual(server.submitTokens, want) {
		t.Fatalf("login attempts = %d, submit tokens = %v, want 2 and %v", server.logins, server.submitTokens, want)
	}
}

func TestTokenRefreshConcurrent(t *testing.T) {
	conn, server := newRefreshTestConn(t, "")
	conn.tokenAt = time.Now().Add(-72 * time.Hour)
	const requests = 16
	start := make(chan struct{})
	tokens := make(chan string, requests)
	var workers sync.WaitGroup
	for request := 0; request < requests; request++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			tokens <- conn.token(context.Background())
		}()
	}
	close(start)
	workers.Wait()
	close(tokens)
	for token := range tokens {
		if token != "session-2" {
			t.Fatalf("token = %q, want session-2", token)
		}
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.logins != 2 {
		t.Fatalf("login attempts = %d, want initial login plus one refresh", server.logins)
	}
}

func TestTokenRefreshOnBulkLoad(t *testing.T) {
	conn, server := newRefreshTestConn(t, "")
	if conn.tokenRefresh != time.Hour {
		t.Fatalf("default refresh interval = %v, want 1 hour", conn.tokenRefresh)
	}
	conn.tokenAt = time.Now().Add(-72 * time.Hour)
	if _, err := conn.FinishBulkloadStreamWriter("stream", BulkloadOptions{Table: "target"}, 0, nil, nil); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.logins != 2 || server.gatewayToken != [2]string{"session-2", "session-2"} {
		t.Fatalf("login attempts = %d, gateway header and body tokens = %v", server.logins, server.gatewayToken)
	}
}

func TestTokenRefreshFailureKeepsCurrentToken(t *testing.T) {
	conn, server := newRefreshTestConn(t, "")
	server.mu.Lock()
	server.failLogin = true
	server.mu.Unlock()
	conn.tokenAt = time.Now().Add(-2 * time.Hour)
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := conn.ExecContext(context.Background(), "SELECT 1", nil); err != nil {
			t.Fatal(err)
		}
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if want := []string{"session-1", "session-1"}; server.logins != 2 || !reflect.DeepEqual(server.submitTokens, want) {
		t.Fatalf("login attempts = %d, submit tokens = %v, want 2 and %v", server.logins, server.submitTokens, want)
	}
}

func TestInvalidTokenRefreshInterval(t *testing.T) {
	for _, value := range []string{"0", "-1", "invalid", "9223372036855"} {
		t.Run(value, func(t *testing.T) {
			_, err := buildClickzettaConn(context.Background(), Config{Params: map[string]*string{"token_expire_time_ms": &value}})
			if err == nil || !strings.Contains(err.Error(), "invalid token_expire_time_ms") {
				t.Fatalf("error = %v, want invalid token_expire_time_ms", err)
			}
		})
	}
}

func TestTokenRefreshIntegration(t *testing.T) {
	config, err := ParseDSN(getTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(NewConnector(ClickzettaDriver{}, *config))
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	checkQuery := func() {
		t.Helper()
		var result int
		if err := conn.QueryRowContext(ctx, "SELECT 1").Scan(&result); err != nil || result != 1 {
			t.Fatalf("SELECT 1 returned %d, error: %v", result, err)
		}
	}
	checkQuery()
	if err := conn.Raw(func(raw interface{}) error {
		expireTestToken(raw.(*ClickzettaConn))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkQuery()
}

func TestTokenRefreshBulkLoadIntegration(t *testing.T) {
	config, err := ParseDSN(getTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	db := sql.OpenDB(NewConnector(ClickzettaDriver{}, *config))
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	table := fmt.Sprintf("goclickzetta_token_bulkload_it_%d", time.Now().UnixNano())
	if _, err := conn.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT)"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, err := conn.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS "+table); err != nil {
			t.Errorf("drop test table: %v", err)
		}
	}()
	if err := conn.Raw(func(raw interface{}) error {
		physicalConn := raw.(*ClickzettaConn)
		expireTestToken(physicalConn)
		stream, err := physicalConn.CreateBulkloadStream(BulkloadOptions{Table: table, Operation: APPEND})
		if err != nil {
			return fmt.Errorf("create stream after token expiry: %w", err)
		}
		defer func() {
			if !stream.Closed {
				if err := stream.Abort(); err != nil {
					t.Errorf("abort test stream: %v", err)
				}
			}
		}()
		writer, err := stream.OpenWriter(0)
		if err != nil {
			return fmt.Errorf("open writer: %w", err)
		}
		row := writer.CreateRow()
		if err := row.SetBigint("id", int64(42)); err != nil {
			return err
		}
		if err := writer.WriteRow(row); err != nil {
			return err
		}
		expireTestToken(physicalConn)
		if err := writer.Close(); err != nil {
			return fmt.Errorf("finish writer after token expiry: %w", err)
		}
		expireTestToken(physicalConn)
		if err := stream.Commit(); err != nil {
			return fmt.Errorf("commit stream after token expiry: %w", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var count, id int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*), MAX(id) FROM "+table).Scan(&count, &id); err != nil || count != 1 || id != 42 {
		t.Fatalf("read back count = %d, id = %d, error: %v", count, id, err)
	}
}

func expireTestToken(conn *ClickzettaConn) {
	conn.tokenMu.Lock()
	defer conn.tokenMu.Unlock()
	conn.cfg.Token = ""
	conn.tokenAt = time.Now().Add(-conn.tokenRefresh)
}

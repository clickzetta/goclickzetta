package goclickzetta

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/valyala/fastjson"
)

// vsqlConnector hands database/sql a fresh mock connection, so the tests go
// through db.Query, db.Exec and prepared statements like an application does.
type vsqlConnector struct {
	mock   InternalClient
	params map[string]*string
}

func (c vsqlConnector) Connect(context.Context) (driver.Conn, error) {
	params := map[string]*string{}
	for k, v := range c.params {
		params[k] = v
	}
	cfg := &Config{Workspace: "ws", VirtualCluster: "vc", Schema: "public", Params: params}
	return newTestConnWithConfig(c.mock, cfg), nil
}

func (c vsqlConnector) Driver() driver.Driver { return ClickzettaDriver{} }

// vsqlResponse is a finished job whose result is one STRING row per value.
func vsqlResponse(t *testing.T, values ...string) []byte {
	t.Helper()
	payload := base64.StdEncoding.EncodeToString(makeIPCStringPayload(t, values))
	return []byte(fmt.Sprintf(`{"status":{"state":"SUCCEED"},"resultSet":{`+
		`"metadata":{"fields":[{"name":"result","type":{"category":"STRING","nullable":true}}]},`+
		`"data":{"data":[%q]}}}`, payload))
}

// vsqlMock answers the n-th submit with responses[n], repeating the last one.
func vsqlMock(responses ...[]byte) *recordingMockClient {
	mock := &recordingMockClient{}
	mock.onPost = func() {
		n := len(mock.requestsTo(string(SubmitJobRequestPath)))
		if n > len(responses) {
			n = len(responses)
		}
		mock.body = responses[n-1]
	}
	return mock
}

func vsqlDB(t *testing.T, mock *recordingMockClient, params map[string]*string) *sql.DB {
	t.Helper()
	db := sql.OpenDB(vsqlConnector{mock: mock, params: params})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

// vsqlSubmits returns the parsed body of every submit request.
func vsqlSubmits(t *testing.T, mock *recordingMockClient) []*fastjson.Value {
	t.Helper()
	var out []*fastjson.Value
	for _, req := range mock.requestsTo(string(SubmitJobRequestPath)) {
		out = append(out, parseRequest(t, req.body))
	}
	return out
}

func vsqlSubmittedSQL(v *fastjson.Value) string {
	return string(v.GetStringBytes("jobDesc", "sqlJob", "query", "0"))
}

func vsqlJobID(v *fastjson.Value) string {
	return string(v.GetStringBytes("jobDesc", "jobId", "id"))
}

// vsqlStore is a presigned URL endpoint that keeps uploaded bodies and serves
// fixed downloads.
type vsqlStore struct {
	mu        sync.Mutex
	uploads   map[string]string
	downloads map[string]string
	srv       *httptest.Server
}

func newVsqlStore(t *testing.T) *vsqlStore {
	t.Helper()
	s := &vsqlStore{uploads: map[string]string{}, downloads: map[string]string{}}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			s.uploads[r.URL.Path] = string(body)
		case http.MethodGet:
			body, ok := s.downloads[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			io.WriteString(w, body)
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *vsqlStore) url(path string) string { return s.srv.URL + path + "?sig=secret" }

func (s *vsqlStore) uploaded() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for k, v := range s.uploads {
		out[k] = v
	}
	return out
}

func vsqlWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func vsqlScan(t *testing.T, rows *sql.Rows) [][]interface{} {
	t.Helper()
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(columns, ",") != "source,target,source_size,target_size,status" {
		t.Fatalf("columns = %v", columns)
	}
	var out [][]interface{}
	for rows.Next() {
		var source, target, status string
		var sourceSize, targetSize int64
		if err := rows.Scan(&source, &target, &sourceSize, &targetSize, &status); err != nil {
			t.Fatal(err)
		}
		out = append(out, []interface{}{source, target, sourceSize, targetSize, status})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func vsqlJSON(v interface{}) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func vsqlPutOutcome(status string, localPaths []string, subdirectory string, urls []string) string {
	return vsqlJSON(map[string]interface{}{
		"status": status,
		"request": map[string]interface{}{
			"command":          "PUT",
			"localPaths":       localPaths,
			"volumeIdentifier": "USER VOLUME",
			"subdirectory":     subdirectory,
		},
		"ticket": map[string]interface{}{"presignedUrls": urls},
	})
}

func vsqlGetOutcome(localPath, file string, urls []string) string {
	return vsqlJSON(map[string]interface{}{
		"status": "SUCCESS",
		"request": map[string]interface{}{
			"command":          "GET",
			"localPaths":       []string{localPath},
			"volumeIdentifier": "USER VOLUME",
			"file":             file,
		},
		"ticket": map[string]interface{}{"presignedUrls": urls},
	})
}

// db.Query on a PUT that starts with a comment uploads the file and returns
// the transfer rows instead of the server's outcome JSON.
func TestVolumeSQL_QueryPutWithLeadingComment(t *testing.T) {
	store := newVsqlStore(t)
	local := filepath.Join(t.TempDir(), "a.csv")
	vsqlWriteFile(t, local, "1,2\n")
	mock := vsqlMock(vsqlResponse(t, vsqlPutOutcome("SUCCESS", []string{local}, "d", []string{store.url("/up/a.csv")})))
	db := vsqlDB(t, mock, nil)

	rows, err := db.Query("-- upload\n/* one file */ PUT '" + local + "' TO USER VOLUME SUBDIRECTORY 'd'")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	got := vsqlScan(t, rows)
	want := []interface{}{local, "d/a.csv", int64(4), int64(4), "SUCCEED"}
	if len(got) != 1 || fmt.Sprint(got[0]) != fmt.Sprint(want) {
		t.Fatalf("rows = %v, want [%v]", got, want)
	}
	if up := store.uploaded(); up["/up/a.csv"] != "1,2\n" || len(up) != 1 {
		t.Fatalf("uploads = %v", up)
	}
	if n := len(vsqlSubmits(t, mock)); n != 1 {
		t.Fatalf("submits = %d, want 1", n)
	}
}

// db.ExecContext on a directory PUT expands it, resubmits with the same flags
// and prefix settings, and reports the job id of the first PUT.
func TestVolumeSQL_ExecPutDirectoryResubmits(t *testing.T) {
	store := newVsqlStore(t)
	dir := t.TempDir()
	local := filepath.Join(dir, "p_1.csv")
	vsqlWriteFile(t, local, "x")
	vsqlWriteFile(t, filepath.Join(dir, "q.csv"), "skip")
	mock := vsqlMock(
		vsqlResponse(t, vsqlJSON(map[string]interface{}{
			"status": "CONTINUE",
			"request": map[string]interface{}{
				"command":          "PUT",
				"localPaths":       []string{dir + "/"},
				"volumeIdentifier": "USER VOLUME",
				"subdirectory":     "d",
				"options":          []map[string]string{{"name": "SOURCE_PREFIX", "value": filepath.Join(dir, "p_")}},
			},
		})),
		vsqlResponse(t, vsqlPutOutcome("SUCCESS", []string{local}, "d", []string{store.url("/up/p_1.csv")})),
	)
	db := vsqlDB(t, mock, nil)
	ctx := WithDriverFlags(context.Background(), DriverFlags{queryTagParam: "tag", "cz.custom": "v"})

	query := "set cz.a=1; PUT '" + dir + "/' TO USER VOLUME SUBDIRECTORY 'd' SOURCE_PREFIX = '" + filepath.Join(dir, "p_") + "'"
	if _, err := db.ExecContext(ctx, query); err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	submits := vsqlSubmits(t, mock)
	if len(submits) != 2 {
		t.Fatalf("submits = %d, want 2", len(submits))
	}
	resubmitted := vsqlSubmittedSQL(submits[1])
	if !strings.Contains(resubmitted, local) || strings.Contains(resubmitted, "q.csv") {
		t.Errorf("resubmitted PUT = %q, want only %s", resubmitted, local)
	}
	for i, s := range submits {
		if tag := string(s.GetStringBytes("jobDesc", "queryTag")); tag != "tag" {
			t.Errorf("submit %d queryTag = %q, want tag", i, tag)
		}
		hints := s.Get("jobDesc", "sqlJob", "sqlConfig", "hint")
		if got := string(hints.GetStringBytes("cz.a")); got != "1" {
			t.Errorf("submit %d hint cz.a = %q, want 1", i, got)
		}
		if got := string(hints.GetStringBytes("cz.custom")); got != "v" {
			t.Errorf("submit %d hint cz.custom = %q, want v", i, got)
		}
	}
	if up := store.uploaded(); len(up) != 1 || up["/up/p_1.csv"] != "x" {
		t.Fatalf("uploads = %v", up)
	}
}

// The driver result of a PUT carries the job id of the first submitted PUT.
func TestVolumeSQL_ExecResultQueryID(t *testing.T) {
	store := newVsqlStore(t)
	local := filepath.Join(t.TempDir(), "a.csv")
	vsqlWriteFile(t, local, "a")
	mock := vsqlMock(vsqlResponse(t, vsqlPutOutcome("SUCCESS", []string{local}, "", []string{store.url("/up/a.csv")})))
	db := vsqlDB(t, mock, nil)
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var result driver.Result
	err = conn.Raw(func(dc interface{}) error {
		var execErr error
		result, execErr = dc.(*ClickzettaConn).ExecContext(context.Background(), "PUT '"+local+"' TO USER VOLUME", nil)
		return execErr
	})
	if err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	submits := vsqlSubmits(t, mock)
	if len(submits) != 1 {
		t.Fatalf("submits = %d, want 1", len(submits))
	}
	czResult, ok := result.(ClickzettaResult)
	if !ok {
		t.Fatalf("result is %T, want ClickzettaResult", result)
	}
	if got, want := czResult.GetQueryID(), vsqlJobID(submits[0]); got != want || got == "" {
		t.Errorf("queryID = %q, want %q", got, want)
	}
	if czResult.GetStatus() != QueryStatusComplete {
		t.Errorf("status = %v, want complete", czResult.GetStatus())
	}
}

// A prepared GET downloads through both Stmt.Query and Stmt.Exec.
func TestVolumeSQL_PreparedGet(t *testing.T) {
	store := newVsqlStore(t)
	store.downloads["/down/a.csv"] = "payload"
	out := t.TempDir()
	mock := vsqlMock(vsqlResponse(t, vsqlGetOutcome(out+"/", "d/a.csv", []string{store.url("/down/a.csv")})))
	db := vsqlDB(t, mock, nil)

	stmt, err := db.Prepare("GET USER VOLUME FILE 'd/a.csv' TO '" + out + "/'")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	rows, err := stmt.Query()
	if err != nil {
		t.Fatalf("Stmt.Query: %v", err)
	}
	target := filepath.Join(out, "a.csv")
	got := vsqlScan(t, rows)
	want := []interface{}{"a.csv", target, int64(7), int64(7), "SUCCEED"}
	if len(got) != 1 || fmt.Sprint(got[0]) != fmt.Sprint(want) {
		t.Fatalf("rows = %v, want [%v]", got, want)
	}
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	if _, err := stmt.Exec(); err != nil {
		t.Fatalf("Stmt.Exec: %v", err)
	}
	if b, err := os.ReadFile(target); err != nil || string(b) != "payload" {
		t.Fatalf("downloaded %q, %v", b, err)
	}
	if n := len(vsqlSubmits(t, mock)); n != 2 {
		t.Fatalf("submits = %d, want 2", n)
	}
}

// A failed transfer reaches db.Exec as an error with the server's text.
func TestVolumeSQL_ExecFailedOutcome(t *testing.T) {
	mock := vsqlMock(vsqlResponse(t, `{"status":"FAILED","error":"volume not found","request":{"command":"PUT"}}`))
	db := vsqlDB(t, mock, nil)
	_, err := db.Exec("put '/tmp/x' to user volume")
	if err == nil || !strings.Contains(err.Error(), "volume not found") {
		t.Fatalf("Exec error = %v, want the server error", err)
	}
}

// Statements that are not PUT or GET still return the server's rows.
func TestVolumeSQL_PlainSQLUnaffected(t *testing.T) {
	for _, query := range []string{
		"select 'put x'",
		"-- PUT 'a' TO USER VOLUME\nselect 'put x'",
		"put_x 'a'",
	} {
		t.Run(query, func(t *testing.T) {
			mock := vsqlMock(vsqlResponse(t, "put x"))
			db := vsqlDB(t, mock, nil)
			var got string
			if err := db.QueryRow(query).Scan(&got); err != nil {
				t.Fatalf("QueryRow: %v", err)
			}
			if got != "put x" {
				t.Errorf("value = %q, want the raw server value", got)
			}
			if n := len(vsqlSubmits(t, mock)); n != 1 {
				t.Errorf("submits = %d, want 1", n)
			}
		})
	}
}

func TestIsVolumeTransferStatement(t *testing.T) {
	cases := map[string]bool{
		"PUT 'a' TO USER VOLUME":              true,
		"  get\tUSER VOLUME FILE 'a' TO 'b'":  true,
		"-- c\nPUT 'a' TO USER VOLUME":        true,
		"/* c */\n-- d\nPut\n'a' TO VOLUME v": true,
		"\nput 'a' to user volume\n;":         true,
		"select 'put x'":                      false,
		"putx 'a'":                            false,
		"put":                                 false,
		"-- PUT 'a'":                          false,
		"/* PUT 'a'":                          false,
		"":                                    false,
	}
	for statement, want := range cases {
		if got := isVolumeTransferStatement(statement); got != want {
			t.Errorf("isVolumeTransferStatement(%q) = %v, want %v", statement, got, want)
		}
	}
}

// Recognition splits the query with the escape mode execInternal uses: under
// quote mode 'C:\' ends the literal, so the trailing PUT is its own statement.
func TestVolumeTransferMode_FollowsEscapeMode(t *testing.T) {
	query := `select 'C:\'; PUT 'a' TO USER VOLUME`
	conn := newTestConnWithConfig(nil, &Config{})
	if _, ok := conn.volumeTransferMode(context.Background(), query); ok {
		t.Errorf("backslash mode: recognised %q as PUT", query)
	}
	ctx := WithDriverFlags(context.Background(), DriverFlags{stringLiteralEscapeModeHint: string(escapeQuote)})
	mode, ok := conn.volumeTransferMode(ctx, query)
	if !ok || mode != escapeQuote {
		t.Errorf("quote mode: got (%q, %v), want (%q, true)", mode, ok, escapeQuote)
	}
	quote := string(escapeQuote)
	dsnConn := newTestConnWithConfig(nil, &Config{Params: map[string]*string{stringLiteralEscapeModeHint: &quote}})
	if _, ok := dsnConn.volumeTransferMode(context.Background(), query); !ok {
		t.Errorf("DSN quote mode: did not recognise %q as PUT", query)
	}
}

// Bulkload PUTs its own files from the raw outcome; the driver must not
// intercept that PUT and upload a second time.
func TestVolumeSQL_BulkloadPutNotIntercepted(t *testing.T) {
	var mu sync.Mutex
	puts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPut {
			puts++
		}
	}))
	defer srv.Close()
	local := filepath.Join(t.TempDir(), "part.parquet")
	vsqlWriteFile(t, local, "parquet")
	mock := vsqlMock(vsqlResponse(t, vsqlJSON(map[string]interface{}{
		"status":  "SUCCESS",
		"request": map[string]interface{}{"command": "PUT", "localPaths": []string{local}},
		"ticket":  map[string]interface{}{"presignedUrls": []string{srv.URL + "/v/part.parquet?sig=x"}, "paths": []string{"txn/part.parquet"}},
	})))
	conn := newTestConnWithConfig(mock, &Config{Workspace: "ws"})
	writer := &BulkloadWriter{Connection: conn, StreamOptions: &BulkloadOptions{Table: "t"}, TxnId: "txn"}

	if err := writer.uploadFiles([]string{local}); err != nil {
		t.Fatalf("uploadFiles: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if puts != 1 {
		t.Errorf("HTTP PUTs = %d, want 1", puts)
	}
	if len(writer.UploadedVolumePaths) != 1 || writer.UploadedVolumePaths[0] != "txn/part.parquet" {
		t.Errorf("UploadedVolumePaths = %v", writer.UploadedVolumePaths)
	}
	if n := len(vsqlSubmits(t, mock)); n != 1 {
		t.Errorf("submits = %d, want 1", n)
	}
}

// vsqlHints returns the sqlJob hints of a submit request.
func vsqlHints(t *testing.T, v *fastjson.Value) map[string]string {
	t.Helper()
	obj := v.GetObject("jobDesc", "sqlJob", "sqlConfig", "hint")
	if obj == nil {
		t.Fatalf("submit has no hints: %s", v)
	}
	out := map[string]string{}
	obj.Visit(func(key []byte, value *fastjson.Value) {
		out[string(key)] = value.String()
	})
	return out
}

// A directory PUT whose path is bound through a placeholder is resubmitted
// with the expanded files written out, and the second request carries the same
// hints and query tag as the first.
func TestVolumeSQL_PutDirectoryBoundPathResubmits(t *testing.T) {
	store := newVsqlStore(t)
	dir := t.TempDir()
	local := filepath.Join(dir, "a.csv")
	vsqlWriteFile(t, local, "x")
	mock := vsqlMock(
		vsqlResponse(t, vsqlJSON(map[string]interface{}{
			"status": "CONTINUE",
			"request": map[string]interface{}{
				"command":          "PUT",
				"localPaths":       []string{dir + "/"},
				"volumeIdentifier": "USER VOLUME",
			},
		})),
		vsqlResponse(t, vsqlPutOutcome("SUCCESS", []string{local}, "", []string{store.url("/up/a.csv")})),
	)
	db := vsqlDB(t, mock, map[string]*string{queryTagParam: strPtr("dsn-tag"), "cz.dsn": strPtr("d")})
	ctx := WithDriverFlags(context.Background(), DriverFlags{"cz.flag": "f"})

	query := "set cz.prefix=p; PUT ? TO USER VOLUME"
	if _, err := db.ExecContext(ctx, query, dir+"/"); err != nil {
		t.Fatalf("ExecContext: %v", err)
	}
	submits := vsqlSubmits(t, mock)
	if len(submits) != 2 {
		t.Fatalf("submits = %d, want 2", len(submits))
	}
	if got := vsqlSubmittedSQL(submits[1]); !strings.Contains(got, "'"+local+"'") {
		t.Errorf("resubmitted PUT = %q, want it to list %s", got, local)
	}
	first, second := vsqlHints(t, submits[0]), vsqlHints(t, submits[1])
	if fmt.Sprint(first) != fmt.Sprint(second) {
		t.Errorf("resubmission hints = %v, want the first request's %v", second, first)
	}
	for _, key := range []string{"cz.prefix", "cz.dsn", "cz.flag"} {
		if _, ok := first[key]; !ok {
			t.Errorf("first submit lacks hint %s: %v", key, first)
		}
	}
	for i, s := range submits {
		if tag := string(s.GetStringBytes("jobDesc", "queryTag")); tag != "dsn-tag" {
			t.Errorf("submit %d queryTag = %q, want dsn-tag", i, tag)
		}
	}
	if up := store.uploaded(); up["/up/a.csv"] != "x" {
		t.Fatalf("uploads = %v", up)
	}
}

// Like JDBC, only the first outcome row counts when the server returns more.
func TestVolumeSQL_QueryUsesFirstOutcomeRow(t *testing.T) {
	store := newVsqlStore(t)
	local := filepath.Join(t.TempDir(), "a.csv")
	vsqlWriteFile(t, local, "abc")
	mock := vsqlMock(vsqlResponse(t,
		vsqlPutOutcome("SUCCESS", []string{local}, "", []string{store.url("/up/a.csv")}),
		"not an outcome",
	))
	db := vsqlDB(t, mock, nil)

	rows, err := db.Query("PUT '" + local + "' TO USER VOLUME")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	got := vsqlScan(t, rows)
	want := []interface{}{local, "a.csv", int64(3), int64(3), "SUCCEED"}
	if len(got) != 1 || fmt.Sprint(got[0]) != fmt.Sprint(want) {
		t.Fatalf("rows = %v, want [%v]", got, want)
	}
}

// A PUT or GET whose job returns no row fails instead of panicking.
func TestVolumeSQL_NoOutcomeRowFails(t *testing.T) {
	for _, query := range []string{"PUT '/tmp/a' TO USER VOLUME", "GET USER VOLUME FILE 'a' TO '/tmp/'"} {
		t.Run(query, func(t *testing.T) {
			mock := vsqlMock(vsqlResponse(t))
			db := vsqlDB(t, mock, nil)
			if _, err := db.Query(query); err == nil {
				t.Fatal("Query: expected an error for a job without result rows")
			}
			if _, err := db.Exec(query); err == nil {
				t.Fatal("Exec: expected an error for a job without result rows")
			}
		})
	}
}

// A failed upload names the file and the PUT job id, and neither the error nor
// the driver log carries the presigned URL signature.
func TestVolumeSQL_FailedUploadHidesSignature(t *testing.T) {
	previous := logger
	logs := &strings.Builder{}
	testLogger := CreateDefaultLogger()
	testLogger.SetOutput(logs)
	if err := testLogger.SetLogLevel("debug"); err != nil {
		t.Fatal(err)
	}
	logger = testLogger
	t.Cleanup(func() { logger = previous })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	local := filepath.Join(t.TempDir(), "a.csv")
	vsqlWriteFile(t, local, "a")
	mock := vsqlMock(vsqlResponse(t, vsqlPutOutcome("SUCCESS", []string{local}, "", []string{srv.URL + "/up/a.csv?sig=TOPSECRET"})))
	db := vsqlDB(t, mock, nil)

	_, err := db.Exec("PUT '" + local + "' TO USER VOLUME")
	if err == nil {
		t.Fatal("expected an error for the rejected upload")
	}
	submits := vsqlSubmits(t, mock)
	if len(submits) != 1 {
		t.Fatalf("submits = %d, want 1", len(submits))
	}
	msg := err.Error()
	for _, want := range []string{local, vsqlJobID(submits[0]), "HTTP 403"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q lacks %q", msg, want)
		}
	}
	if strings.Contains(msg, "TOPSECRET") {
		t.Errorf("error leaks the signature: %q", msg)
	}
	if strings.Contains(logs.String(), "TOPSECRET") {
		t.Errorf("log leaks the signature:\n%s", logs.String())
	}
}

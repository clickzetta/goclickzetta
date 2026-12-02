package goclickzetta

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const vtSignature = "X-Signature=TOPSECRET"

// vtCall records one submission made through the stub volumeExecFunc.
type vtCall struct {
	query string
	args  []driver.NamedValue
	flags DriverFlags
}

// vtStub replays outcomes in order and records every call.
type vtStub struct {
	mu       sync.Mutex
	calls    []vtCall
	outcomes []string
	next     func(n int) string
}

func (s *vtStub) exec(ctx context.Context, query string, args []driver.NamedValue) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	flags := DriverFlags{}
	for k, v := range GetDriverFlags(ctx) {
		flags[k] = v
	}
	s.calls = append(s.calls, vtCall{query: query, args: args, flags: flags})
	n := len(s.calls)
	jobID := "job-" + string(rune('0'+n%10))
	if s.next != nil {
		return s.next(n), jobID, nil
	}
	if n > len(s.outcomes) {
		return "", "", errors.New("unexpected submission")
	}
	return s.outcomes[n-1], jobID, nil
}

func vtJSON(t *testing.T, v map[string]interface{}) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func vtOutcome(t *testing.T, status, command string, req map[string]interface{}, urls []string, marker string) string {
	t.Helper()
	if req == nil {
		req = map[string]interface{}{}
	}
	req["command"] = command
	o := map[string]interface{}{
		"request": req,
		"ticket":  map[string]interface{}{"presignedUrls": urls},
	}
	if status != "" {
		o["status"] = status
	}
	if marker != "" {
		o["nextMarker"] = marker
	}
	return vtJSON(t, o)
}

// vtServer stores PUT bodies by path and serves GET bodies from objects.
type vtServer struct {
	*httptest.Server
	mu       sync.Mutex
	uploaded map[string]string
	objects  map[string]string
	fail     map[string]int
}

func newVTServer(t *testing.T) *vtServer {
	s := &vtServer{uploaded: map[string]string{}, objects: map[string]string{}, fail: map[string]int{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		code, failing := s.fail[r.URL.Path]
		obj, hasObj := s.objects[r.URL.Path]
		s.mu.Unlock()
		if failing {
			w.WriteHeader(code)
			return
		}
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			s.mu.Lock()
			s.uploaded[r.URL.Path] = string(body)
			s.mu.Unlock()
		case http.MethodGet:
			if !hasObj {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			io.WriteString(w, obj)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *vtServer) url(p string) string {
	return s.URL + p + "?" + vtSignature
}

func vtWriteFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func vtReadRows(t *testing.T, res *volumeTransferResult) [][]driver.Value {
	t.Helper()
	rows := res.rows()
	defer rows.Close()
	if got := rows.Columns(); !reflect.DeepEqual(got, []string{"source", "target", "source_size", "target_size", "status"}) {
		t.Fatalf("columns = %v", got)
	}
	var out [][]driver.Value
	for {
		dest := make([]driver.Value, 5)
		if err := rows.Next(dest); err == io.EOF {
			return out
		} else if err != nil {
			t.Fatal(err)
		}
		out = append(out, dest)
	}
}

func TestVolumePutSuccess(t *testing.T) {
	srv := newVTServer(t)
	dir := t.TempDir()
	f1 := filepath.Join(dir, "a.csv")
	f2 := filepath.Join(dir, "b.csv")
	vtWriteFile(t, f1, "aaa")
	vtWriteFile(t, f2, "bbbbb")

	cases := []struct {
		name    string
		req     map[string]interface{}
		targets []string
	}{
		{"subdirectory", map[string]interface{}{"subdirectory": "d"}, []string{"d/a.csv", "d/b.csv"}},
		{"subdirectory with slash", map[string]interface{}{"subdirectory": "d/"}, []string{"d/a.csv", "d/b.csv"}},
		{"file", map[string]interface{}{"file": "x/y.csv"}, []string{"x/y.csv", "x/y.csv"}},
		{"bare", map[string]interface{}{}, []string{"a.csv", "b.csv"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.req["localPaths"] = []string{f1, f2}
			tc.req["volumeIdentifier"] = "USER VOLUME"
			// Status omitted: proto3 JSON leaves out SUCCESS.
			stub := &vtStub{outcomes: []string{vtOutcome(t, "", "PUT", tc.req, []string{srv.url("/v/1"), srv.url("/v/2")}, "")}}
			query := "PUT '" + f1 + "','" + f2 + "' TO USER VOLUME"
			res, err := runVolumeTransfer(context.Background(), stub.exec, query, nil, escapeBackslash)
			if err != nil {
				t.Fatal(err)
			}
			if res.JobID != "job-1" || res.Command != "PUT" {
				t.Fatalf("result = %+v", res)
			}
			want := [][]driver.Value{
				{f1, tc.targets[0], int64(3), int64(3), "SUCCEED"},
				{f2, tc.targets[1], int64(5), int64(5), "SUCCEED"},
			}
			if got := vtReadRows(t, res); !reflect.DeepEqual(got, want) {
				t.Fatalf("rows = %v, want %v", got, want)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if srv.uploaded["/v/1"] != "aaa" || srv.uploaded["/v/2"] != "bbbbb" {
				t.Fatalf("uploaded = %v", srv.uploaded)
			}
			if len(stub.calls) != 1 || stub.calls[0].query != query {
				t.Fatalf("calls = %+v", stub.calls)
			}
		})
	}
}

func TestVolumePutContinueExpandsDirectory(t *testing.T) {
	srv := newVTServer(t)
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	vtWriteFile(t, filepath.Join(data, "a1.csv"), "1")
	vtWriteFile(t, filepath.Join(data, "b1.csv"), "2")
	vtWriteFile(t, filepath.Join(data, "a_sub", "x.csv"), "3")
	vtWriteFile(t, filepath.Join(data, "sub", "a2.csv"), "6")
	outside := filepath.Join(dir, "outside")
	vtWriteFile(t, filepath.Join(outside, "a_in_linked_dir.csv"), "4")
	vtWriteFile(t, filepath.Join(dir, "target.csv"), "55")
	if err := os.Symlink(filepath.Join(dir, "target.csv"), filepath.Join(data, "a_link.csv")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(data, "a_dirlink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing"), filepath.Join(data, "a_broken")); err != nil {
		t.Fatal(err)
	}

	wantFiles := []string{
		filepath.Join(data, "a1.csv"),
		filepath.Join(data, "a_link.csv"),
		filepath.Join(data, "a_sub", "x.csv"),
	}
	sort.Strings(wantFiles)
	// The server returns SOURCE_PREFIX without quotes and matches it against
	// the whole local path, so sub/a2.csv and b1.csv are left out.
	prefix := filepath.Join(data, "a")

	for _, local := range []string{data + "/", data + "/*"} {
		t.Run(local, func(t *testing.T) {
			first := vtOutcome(t, "CONTINUE", "PUT", map[string]interface{}{
				"localPaths":       []string{local},
				"volumeIdentifier": "USER VOLUME",
				"subdirectory":     "d",
				"options":          []map[string]string{{"name": "SOURCE_PREFIX", "value": prefix}, {"name": "OVERWRITE", "value": "true"}},
			}, nil, "")
			var urls []string
			for i := range wantFiles {
				urls = append(urls, srv.url("/c/"+string(rune('a'+i))))
			}
			second := vtOutcome(t, "SUCCESS", "PUT", map[string]interface{}{
				"localPaths":       wantFiles,
				"volumeIdentifier": "USER VOLUME",
				"subdirectory":     "d",
			}, urls, "")
			stub := &vtStub{outcomes: []string{first, second}}
			ctx := WithDriverFlags(context.Background(), DriverFlags{"cz.x": "1", "query_tag": "t"})
			query := "set cz.y=2;query_tag='p';PUT ? TO USER VOLUME SUBDIRECTORY 'd' SOURCE_PREFIX = 'a'"
			args := []driver.NamedValue{{Ordinal: 1, Value: local}}
			res, err := runVolumeTransfer(ctx, stub.exec, query, args, escapeBackslash)
			if err != nil {
				t.Fatal(err)
			}
			if len(stub.calls) != 2 {
				t.Fatalf("calls = %d", len(stub.calls))
			}
			re := stub.calls[1]
			if !reflect.DeepEqual(re.flags, stub.calls[0].flags) || re.flags["query_tag"] != "t" {
				t.Fatalf("resubmission flags = %v, first = %v", re.flags, stub.calls[0].flags)
			}
			if re.args != nil {
				t.Fatalf("resubmission args = %v", re.args)
			}
			stmts := splitSQL(re.query, escapeBackslash)
			if len(stmts) != 3 || stmts[0] != "set cz.y=2" || stmts[1] != "query_tag='p'" {
				t.Fatalf("resubmitted query = %q", re.query)
			}
			var lits []string
			for _, f := range wantFiles {
				lits = append(lits, "'"+f+"'")
			}
			wantPut := "PUT " + strings.Join(lits, ", ") + " TO USER VOLUME SUBDIRECTORY 'd' SOURCE_PREFIX = '" + prefix + "' OVERWRITE = true"
			if stmts[2] != wantPut {
				t.Fatalf("PUT = %q\nwant  %q", stmts[2], wantPut)
			}
			rows := vtReadRows(t, res)
			if len(rows) != len(wantFiles) || rows[1][0] != filepath.Join(data, "a_link.csv") || rows[1][2] != int64(2) {
				t.Fatalf("rows = %v", rows)
			}
			if res.JobID != "job-1" {
				t.Fatalf("job id = %s", res.JobID)
			}
		})
	}
}

// TestVolumePutTargetFromTicketPaths checks that the volume file reported for
// each upload comes from ticket.paths, which reflects SOURCE_PREFIX, and
// falls back to the JDBC naming when the server omits it.
func TestVolumePutTargetFromTicketPaths(t *testing.T) {
	srv := newVTServer(t)
	dir := t.TempDir()
	a := filepath.Join(dir, "sub", "a.csv")
	b := filepath.Join(dir, "b.csv")
	vtWriteFile(t, a, "1")
	vtWriteFile(t, b, "2")
	o := map[string]interface{}{
		"request": map[string]interface{}{
			"command": "PUT", "localPaths": []string{a, b},
			"volumeIdentifier": "USER VOLUME", "subdirectory": "d",
		},
		"ticket": map[string]interface{}{
			"presignedUrls": []string{srv.url("/t/a"), srv.url("/t/b")},
			"paths":         []string{"d/sub/a.csv", ""},
		},
	}
	stub := &vtStub{outcomes: []string{vtJSON(t, o)}}
	res, err := runVolumeTransfer(context.Background(), stub.exec, "PUT 'x' TO USER VOLUME", nil, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	rows := vtReadRows(t, res)
	if len(rows) != 2 || rows[0][1] != "d/sub/a.csv" || rows[1][1] != "d/b.csv" {
		t.Fatalf("rows = %v", rows)
	}
}

func TestVolumePutContinueEscapeModes(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, `it's\x`)
	file := filepath.Join(data, `o'k\.csv`)
	vtWriteFile(t, file, "z")

	cases := []struct {
		mode    sqlEscapeMode
		encoded func(string) string
	}{
		{escapeBackslash, func(s string) string {
			return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
		}},
		{escapeQuote, func(s string) string { return "'" + strings.ReplaceAll(s, `'`, `''`) + "'" }},
	}
	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			first := vtOutcome(t, "CONTINUE", "PUT", map[string]interface{}{
				"localPaths":       []string{data + "/"},
				"volumeIdentifier": "USER VOLUME",
				"file":             `f'\.csv`,
			}, nil, "")
			stub := &vtStub{outcomes: []string{first, vtOutcome(t, "FAILED", "PUT", nil, nil, "")}}
			_, err := runVolumeTransfer(context.Background(), stub.exec, "set a=b;PUT 'x/' TO USER VOLUME", nil, tc.mode)
			if err == nil {
				t.Fatal("expected error from the FAILED resubmission")
			}
			want := "set a=b;PUT " + tc.encoded(file) + " TO USER VOLUME FILE " + tc.encoded(`f'\.csv`)
			if got := stub.calls[1].query; got != want {
				t.Fatalf("query = %q\nwant    %q", got, want)
			}
			// The literal must survive the splitter under the same mode.
			stmts := splitSQL(stub.calls[1].query, tc.mode)
			if len(stmts) != 2 {
				t.Fatalf("split = %q", stmts)
			}
		})
	}
}

func TestVolumePutContinueNoFiles(t *testing.T) {
	dir := t.TempDir()
	vtWriteFile(t, filepath.Join(dir, "b.csv"), "x")
	stub := &vtStub{outcomes: []string{vtOutcome(t, "CONTINUE", "PUT", map[string]interface{}{
		"localPaths":       []string{dir + "/"},
		"volumeIdentifier": "USER VOLUME",
		"options":          []map[string]string{{"name": "source_prefix", "value": filepath.Join(dir, "a")}},
	}, nil, "")}}
	_, err := runVolumeTransfer(context.Background(), stub.exec, "PUT 'x' TO USER VOLUME", nil, escapeBackslash)
	if err == nil || !strings.Contains(err.Error(), "no local file") {
		t.Fatalf("err = %v", err)
	}
	if len(stub.calls) != 1 {
		t.Fatalf("calls = %d", len(stub.calls))
	}
}

func TestVolumePutContinueTwiceFails(t *testing.T) {
	dir := t.TempDir()
	vtWriteFile(t, filepath.Join(dir, "a.csv"), "x")
	c := vtOutcome(t, "CONTINUE", "PUT", map[string]interface{}{
		"localPaths": []string{dir + "/"}, "volumeIdentifier": "USER VOLUME",
	}, nil, "")
	stub := &vtStub{outcomes: []string{c, c}}
	_, err := runVolumeTransfer(context.Background(), stub.exec, "PUT 'x' TO USER VOLUME", nil, escapeBackslash)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestVolumeTransferFailedStatus(t *testing.T) {
	for _, cmd := range []string{"PUT", "GET"} {
		stub := &vtStub{outcomes: []string{vtOutcome(t, "FAILED", cmd, nil, nil, "")}}
		var o map[string]interface{}
		json.Unmarshal([]byte(stub.outcomes[0]), &o)
		o["error"] = "volume not found"
		stub.outcomes[0] = vtJSON(t, o)
		_, err := runVolumeTransfer(context.Background(), stub.exec, cmd+" x", nil, escapeBackslash)
		if err == nil || !strings.Contains(err.Error(), "volume not found") || !strings.Contains(err.Error(), "job-1") {
			t.Fatalf("%s err = %v", cmd, err)
		}
	}
}

func TestVolumeTransferBoundaryErrors(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "a.csv")
	vtWriteFile(t, f, "x")
	cases := map[string]string{
		"empty outcome":   "",
		"invalid json":    "{",
		"unknown command": vtOutcome(t, "SUCCESS", "LIST", nil, nil, ""),
		"unknown status":  vtOutcome(t, "MAYBE", "PUT", nil, nil, ""),
		"too few urls": vtOutcome(t, "SUCCESS", "PUT", map[string]interface{}{
			"localPaths": []string{f, f},
		}, []string{"http://127.0.0.1/a"}, ""),
		"get without local path": vtOutcome(t, "SUCCESS", "GET", nil, []string{"http://127.0.0.1/a"}, ""),
	}
	for name, outcome := range cases {
		t.Run(name, func(t *testing.T) {
			stub := &vtStub{outcomes: []string{outcome}}
			if _, err := runVolumeTransfer(context.Background(), stub.exec, "PUT x", nil, escapeBackslash); err == nil {
				t.Fatal("expected error")
			}
		})
	}

	t.Run("exec error", func(t *testing.T) {
		want := errors.New("no rows")
		exec := func(context.Context, string, []driver.NamedValue) (string, string, error) { return "", "", want }
		if _, err := runVolumeTransfer(context.Background(), exec, "PUT x", nil, escapeBackslash); !errors.Is(err, want) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("invalid mode", func(t *testing.T) {
		stub := &vtStub{}
		if _, err := runVolumeTransfer(context.Background(), stub.exec, "PUT x", nil, "nope"); err == nil || len(stub.calls) != 0 {
			t.Fatalf("err = %v calls = %d", err, len(stub.calls))
		}
	})
}

func TestVolumeStatusNumber(t *testing.T) {
	o, err := parseVolumeTransferOutcome(`{"status":2,"request":{"command":"get"}}`)
	if err != nil || o.Status != volumeStatusContinue || o.Request.Command != "GET" {
		t.Fatalf("outcome = %+v err = %v", o, err)
	}
}

func TestVolumePutHTTPFailureHidesSignature(t *testing.T) {
	srv := newVTServer(t)
	srv.fail["/bad"] = http.StatusForbidden
	dir := t.TempDir()
	good := filepath.Join(dir, "good.csv")
	bad := filepath.Join(dir, "bad.csv")
	missing := filepath.Join(dir, "missing.csv")
	refused := filepath.Join(dir, "refused.csv")
	vtWriteFile(t, good, "g")
	vtWriteFile(t, bad, "b")
	vtWriteFile(t, refused, "r")

	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL + "/x?" + vtSignature
	closed.Close()

	stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "PUT", map[string]interface{}{
		"localPaths": []string{good, bad, missing, refused},
	}, []string{srv.url("/good"), srv.url("/bad"), srv.url("/missing"), closedURL}, "")}}
	_, err := runVolumeTransfer(context.Background(), stub.exec, "PUT x", nil, escapeBackslash)
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	for _, want := range []string{"3 of 4", bad, missing, refused, "HTTP 403", "job-1"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q lacks %q", msg, want)
		}
	}
	if strings.Contains(msg, good) {
		t.Errorf("error lists the uploaded file: %q", msg)
	}
	if strings.Contains(msg, "TOPSECRET") || strings.Contains(msg, "X-Signature") {
		t.Errorf("error leaks the signature: %q", msg)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.uploaded["/good"] != "g" {
		t.Errorf("good file was not uploaded: %v", srv.uploaded)
	}
}

func TestVolumePutConcurrencyLimit(t *testing.T) {
	var inFlight, peak int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&inFlight, 1)
		for {
			p := atomic.LoadInt32(&peak)
			if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		io.Copy(io.Discard, r.Body)
		atomic.AddInt32(&inFlight, -1)
	}))
	defer srv.Close()
	dir := t.TempDir()
	var files, urls []string
	for i := 0; i < 20; i++ {
		f := filepath.Join(dir, "f"+string(rune('a'+i)))
		vtWriteFile(t, f, "x")
		files = append(files, f)
		urls = append(urls, srv.URL+"/"+string(rune('a'+i)))
	}
	stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "PUT", map[string]interface{}{"localPaths": files}, urls, "")}}
	res, err := runVolumeTransfer(context.Background(), stub.exec, "PUT x", nil, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 20 {
		t.Fatalf("rows = %d", len(res.Rows))
	}
	if p := atomic.LoadInt32(&peak); p > maxVolumeTransferConcurrency || p < 2 {
		t.Fatalf("peak concurrency = %d", p)
	}
}

func TestVolumePutCancelledContext(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
	}))
	defer srv.Close()
	dir := t.TempDir()
	f := filepath.Join(dir, "a")
	vtWriteFile(t, f, "x")
	ctx, cancel := context.WithCancel(context.Background())
	exec := func(context.Context, string, []driver.NamedValue) (string, string, error) {
		cancel()
		return vtOutcome(t, "SUCCESS", "PUT", map[string]interface{}{"localPaths": []string{f}}, []string{srv.URL + "/a"}, ""), "job-1", nil
	}
	_, err := runVolumeTransfer(ctx, exec, "PUT x", nil, escapeBackslash)
	if err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("err = %v", err)
	}
	if atomic.LoadInt32(&hits) != 0 {
		t.Fatalf("upload ran after cancel")
	}
}

func TestVolumeGetTargets(t *testing.T) {
	srv := newVTServer(t)
	srv.objects["/vol/d/a.csv"] = "hello"
	srv.objects["/vol/d/b%20c.csv"] = "x"
	srv.objects["/vol/d/b c.csv"] = "world!"

	t.Run("existing directory with file", func(t *testing.T) {
		dir := t.TempDir()
		stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
			"localPaths": []string{dir}, "file": "d/a.csv",
		}, []string{srv.url("/vol/d/a.csv")}, "")}}
		res, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(dir, "a.csv")
		want := [][]driver.Value{{"a.csv", target, int64(5), int64(5), "SUCCEED"}}
		if got := vtReadRows(t, res); !reflect.DeepEqual(got, want) {
			t.Fatalf("rows = %v want %v", got, want)
		}
		if b, _ := os.ReadFile(target); string(b) != "hello" {
			t.Fatalf("content = %q", b)
		}
	})

	t.Run("missing directory with trailing separator and names from URL", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "new", "out") + "/"
		stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
			"localPaths": []string{dir},
		}, []string{srv.url("/vol/d/a.csv"), srv.url("/vol/d/b%20c.csv")}, "")}}
		res, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err != nil {
			t.Fatal(err)
		}
		rows := vtReadRows(t, res)
		if len(rows) != 2 || rows[1][0] != "b c.csv" || rows[1][1] != filepath.Join(dir, "b c.csv") || rows[1][2] != int64(6) {
			t.Fatalf("rows = %v", rows)
		}
	})

	t.Run("file path", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "renamed.txt")
		stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
			"localPaths": []string{target},
		}, []string{srv.url("/vol/d/a.csv")}, "")}}
		res, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err != nil {
			t.Fatal(err)
		}
		rows := vtReadRows(t, res)
		if len(rows) != 1 || rows[0][0] != "a.csv" || rows[0][1] != target {
			t.Fatalf("rows = %v", rows)
		}
	})

	t.Run("relative target is reported absolute", func(t *testing.T) {
		dir := t.TempDir()
		wd, _ := os.Getwd()
		if err := os.Chdir(dir); err != nil {
			t.Fatal(err)
		}
		defer os.Chdir(wd)
		stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
			"localPaths": []string{"out.csv"},
		}, []string{srv.url("/vol/d/a.csv")}, "")}}
		res, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err != nil {
			t.Fatal(err)
		}
		if got := res.Rows[0][1].(string); !filepath.IsAbs(got) {
			t.Fatalf("target = %q", got)
		}
	})
}

func TestVolumeGetInvalidNames(t *testing.T) {
	dir := t.TempDir()
	for name, u := range map[string]string{
		"trailing slash":  "http://127.0.0.1/vol/d/?" + vtSignature,
		"dot dot":         "http://127.0.0.1/vol/..?" + vtSignature,
		"encoded dot dot": "http://127.0.0.1/vol/%2E%2E?" + vtSignature,
	} {
		t.Run(name, func(t *testing.T) {
			stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
				"localPaths": []string{dir},
			}, []string{u}, "")}}
			_, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
			if err == nil || !strings.Contains(err.Error(), "invalid volume file name") {
				t.Fatalf("err = %v", err)
			}
		})
	}
	stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
		"localPaths": []string{dir}, "file": "d/..",
	}, []string{"http://127.0.0.1/x"}, "")}}
	if _, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash); err == nil {
		t.Fatal("expected error for file d/..")
	}
}

func TestVolumeGetDuplicateNamesRunSerially(t *testing.T) {
	var inFlight, peak int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&inFlight, 1)
		defer atomic.AddInt32(&inFlight, -1)
		for {
			p := atomic.LoadInt32(&peak)
			if n <= p || atomic.CompareAndSwapInt32(&peak, p, n) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		switch r.URL.Path {
		case "/vol/d/x/a.csv":
			io.WriteString(w, "first-and-longer")
		case "/vol/d/y/a.csv":
			io.WriteString(w, "second")
		default:
			io.WriteString(w, "other")
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
		"localPaths": []string{dir},
	}, []string{
		srv.URL + "/vol/d/x/a.csv?" + vtSignature,
		srv.URL + "/vol/d/b.csv?" + vtSignature,
		srv.URL + "/vol/d/y/a.csv?" + vtSignature,
	}, "")}}
	res, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	if p := atomic.LoadInt32(&peak); p != 1 {
		t.Fatalf("peak concurrency = %d, want 1 when targets collide", p)
	}
	target := filepath.Join(dir, "a.csv")
	if b, _ := os.ReadFile(target); string(b) != "second" {
		t.Fatalf("a.csv = %q, want the later download", b)
	}
	rows := vtReadRows(t, res)
	if len(rows) != 3 || rows[0][1] != target || rows[2][1] != target || rows[2][4] != "SUCCEED" {
		t.Fatalf("rows = %v", rows)
	}
}

func TestVolumeGetFailureRemovesPartialFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/vol/partial.csv":
			w.Header().Set("Content-Length", "100")
			io.WriteString(w, "only ten b")
		case "/vol/denied.csv":
			w.WriteHeader(http.StatusForbidden)
		default:
			io.WriteString(w, "ok")
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	existing := filepath.Join(dir, "denied.csv")
	vtWriteFile(t, existing, "keep")
	stub := &vtStub{outcomes: []string{vtOutcome(t, "SUCCESS", "GET", map[string]interface{}{
		"localPaths": []string{dir},
	}, []string{
		srv.URL + "/vol/partial.csv?" + vtSignature,
		srv.URL + "/vol/denied.csv?" + vtSignature,
		srv.URL + "/vol/fine.csv?" + vtSignature,
	}, "")}}
	_, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	for _, want := range []string{"2 of 3", "partial.csv", "denied.csv", "HTTP 403", "GET job job-1"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q lacks %q", msg, want)
		}
	}
	if strings.Contains(msg, "TOPSECRET") {
		t.Errorf("error leaks the signature: %q", msg)
	}
	if _, err := os.Stat(filepath.Join(dir, "partial.csv")); !os.IsNotExist(err) {
		t.Errorf("partial file left behind: %v", err)
	}
	if b, _ := os.ReadFile(existing); string(b) != "keep" {
		t.Errorf("failed GET clobbered an existing file: %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "fine.csv")); string(b) != "ok" {
		t.Errorf("fine.csv = %q", b)
	}
}

func TestVolumeGetPagination(t *testing.T) {
	srv := newVTServer(t)
	for _, p := range []string{"/v/a", "/v/b", "/v/c", "/v/d"} {
		srv.objects[p] = "x"
	}
	dir := t.TempDir()
	req := func() map[string]interface{} { return map[string]interface{}{"localPaths": []string{dir}} }
	stub := &vtStub{outcomes: []string{
		vtOutcome(t, "CONTINUE", "GET", req(), []string{srv.url("/v/a"), srv.url("/v/b")}, "m1"),
		vtOutcome(t, "CONTINUE", "GET", req(), []string{srv.url("/v/c")}, "m2"),
		vtOutcome(t, "SUCCESS", "GET", req(), []string{srv.url("/v/d")}, ""),
	}}
	ctx := WithDriverFlags(context.Background(), DriverFlags{"query_tag": "t"})
	query := "query_tag='p'; GET USER VOLUME SUBDIRECTORY ? TO '" + dir + "'"
	args := []driver.NamedValue{{Ordinal: 1, Value: "d"}}
	res, err := runVolumeTransfer(ctx, stub.exec, query, args, escapeBackslash)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 4 || res.JobID != "job-1" {
		t.Fatalf("rows = %d job = %s", len(res.Rows), res.JobID)
	}
	wantMarkers := []string{"", "m1", "m2"}
	if len(stub.calls) != 3 {
		t.Fatalf("calls = %d", len(stub.calls))
	}
	for i, c := range stub.calls {
		if c.flags[volumeNextMarkerFlag] != wantMarkers[i] {
			t.Errorf("call %d marker = %q want %q", i, c.flags[volumeNextMarkerFlag], wantMarkers[i])
		}
		if c.flags["query_tag"] != "t" || c.query != query || !reflect.DeepEqual(c.args, args) {
			t.Errorf("call %d = %+v", i, c)
		}
	}
}

func TestVolumeGetPaginationGuards(t *testing.T) {
	dir := t.TempDir()
	t.Run("repeated marker", func(t *testing.T) {
		o := vtOutcome(t, "CONTINUE", "GET", map[string]interface{}{"localPaths": []string{dir}}, nil, "same")
		stub := &vtStub{outcomes: []string{o, o}}
		_, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err == nil || !strings.Contains(err.Error(), "same next marker") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("round limit", func(t *testing.T) {
		stub := &vtStub{next: func(n int) string {
			return vtOutcome(t, "CONTINUE", "GET", map[string]interface{}{"localPaths": []string{dir}}, nil, "m"+strings.Repeat("x", n))
		}}
		_, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err == nil || !strings.Contains(err.Error(), "1000 pages") {
			t.Fatalf("err = %v", err)
		}
		if len(stub.calls) != maxVolumeTransferRounds {
			t.Fatalf("calls = %d", len(stub.calls))
		}
	})
	t.Run("later page fails", func(t *testing.T) {
		stub := &vtStub{outcomes: []string{
			vtOutcome(t, "CONTINUE", "GET", map[string]interface{}{"localPaths": []string{dir}}, nil, "m1"),
			vtOutcome(t, "FAILED", "GET", nil, nil, ""),
		}}
		_, err := runVolumeTransfer(context.Background(), stub.exec, "GET x", nil, escapeBackslash)
		if err == nil || !strings.Contains(err.Error(), "job-2") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestRedactURL(t *testing.T) {
	got := redactURL("https://u:p@host/a/b.csv?X-Signature=s&x=1#frag")
	if got != "https://host/a/b.csv" {
		t.Fatalf("redactURL = %q", got)
	}
}

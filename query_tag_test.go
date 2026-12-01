package goclickzetta

import (
	"context"
	"strings"
	"testing"

	"github.com/valyala/fastjson"
)

// runQueryTag executes query on a mock connection and returns the submit body.
func runQueryTag(t *testing.T, ctx context.Context, dsnTag *string, query string) ([]byte, error) {
	t.Helper()
	mock := &capturingMockClient{
		postResponses: []mockResponse{{body: []byte(`{"status":{"state":"SUCCEED"}}`)}},
	}
	cfg := &Config{
		Workspace:      "ws",
		VirtualCluster: "vc",
		Schema:         "public",
		Params:         map[string]*string{},
	}
	if dsnTag != nil {
		cfg.Params[queryTagParam] = dsnTag
	}
	conn := newTestConnWithConfig(mock, cfg)
	_, err := conn.execInternal(ctx, query, nil)
	return mock.lastBody, err
}

func strPtr(s string) *string { return &s }

// queryTagOf returns jobDesc.queryTag and whether the field is present.
func queryTagOf(t *testing.T, body []byte) (string, bool) {
	t.Helper()
	v, err := fastjson.ParseBytes(body)
	if err != nil {
		t.Fatalf("parse request body: %v", err)
	}
	tag := v.Get("jobDesc", "queryTag")
	if tag == nil {
		return "", false
	}
	return string(tag.GetStringBytes()), true
}

func assertNoQueryTagHint(t *testing.T, body []byte) {
	t.Helper()
	v, err := fastjson.ParseBytes(body)
	if err != nil {
		t.Fatalf("parse request body: %v", err)
	}
	hints := v.GetObject("jobDesc", "sqlJob", "sqlConfig", "hint")
	if hints == nil {
		t.Fatalf("request body has no sqlJob hints: %s", body)
	}
	hints.Visit(func(key []byte, _ *fastjson.Value) {
		if strings.EqualFold(string(key), queryTagParam) {
			t.Errorf("hints contain %q, want it sent only as jobDesc.queryTag", key)
		}
	})
}

func TestQueryTag_FromDSN(t *testing.T) {
	body, err := runQueryTag(t, context.Background(), strPtr("abc"), "select 1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tag, ok := queryTagOf(t, body); !ok || tag != "abc" {
		t.Errorf("queryTag = %q (present %v), want %q", tag, ok, "abc")
	}
	assertNoQueryTagHint(t, body)
}

func TestQueryTag_FromDriverFlags(t *testing.T) {
	ctx := WithDriverFlags(context.Background(), DriverFlags{queryTagParam: "f"})
	body, err := runQueryTag(t, ctx, nil, "select 1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tag, ok := queryTagOf(t, body); !ok || tag != "f" {
		t.Errorf("queryTag = %q (present %v), want %q", tag, ok, "f")
	}
	assertNoQueryTagHint(t, body)
}

func TestQueryTag_FromStatementPrefix(t *testing.T) {
	for _, query := range []string{
		"set query_tag='p'; select 1",
		"query_tag=p; select 1",
		`SET QUERY_TAG="p"; select 1`,
		"Query_Tag = 'p' ;\nselect 1",
	} {
		t.Run(query, func(t *testing.T) {
			body, err := runQueryTag(t, context.Background(), nil, query)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tag, ok := queryTagOf(t, body); !ok || tag != "p" {
				t.Errorf("queryTag = %q (present %v), want %q", tag, ok, "p")
			}
			assertNoQueryTagHint(t, body)
			if sql := jsonStr(body, "jobDesc", "sqlJob", "query"); strings.Contains(strings.ToLower(sql), "query_tag") {
				t.Errorf("statement sent to the server still contains the prefix: %q", sql)
			}
		})
	}
}

func TestQueryTag_PrefixQuotesRemovedOnlyWhenMatching(t *testing.T) {
	cases := map[string]string{
		`'p'`:   "p",
		`"p"`:   "p",
		`'p"`:   `'p"`,
		`''p''`: "'p'",
		`'`:     "'",
		`p`:     "p",
	}
	for in, want := range cases {
		if got := unquotePrefixValue(in); got != want {
			t.Errorf("unquotePrefixValue(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestQueryTag_Priority(t *testing.T) {
	flagCtx := WithDriverFlags(context.Background(), DriverFlags{queryTagParam: "flag"})
	emptyFlagCtx := WithDriverFlags(context.Background(), DriverFlags{queryTagParam: ""})
	cases := []struct {
		name  string
		ctx   context.Context
		dsn   *string
		query string
		want  string
	}{
		{"flag over prefix and dsn", flagCtx, strPtr("dsn"), "set query_tag='prefix'; select 1", "flag"},
		{"prefix over dsn", context.Background(), strPtr("dsn"), "set query_tag='prefix'; select 1", "prefix"},
		{"empty flag keeps prefix", emptyFlagCtx, strPtr("dsn"), "set query_tag='prefix'; select 1", "prefix"},
		{"empty prefix keeps dsn", context.Background(), strPtr("dsn"), "set query_tag=''; select 1", "dsn"},
		{"empty flag and prefix keep dsn", emptyFlagCtx, strPtr("dsn"), "set query_tag=''; select 1", "dsn"},
		{"flag over dsn", flagCtx, strPtr("dsn"), "select 1", "flag"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := runQueryTag(t, tc.ctx, tc.dsn, tc.query)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tag, ok := queryTagOf(t, body); !ok || tag != tc.want {
				t.Errorf("queryTag = %q (present %v), want %q", tag, ok, tc.want)
			}
			assertNoQueryTagHint(t, body)
		})
	}
}

func TestQueryTag_AbsentWhenNotSet(t *testing.T) {
	emptyFlagCtx := WithDriverFlags(context.Background(), DriverFlags{queryTagParam: ""})
	cases := []struct {
		name  string
		ctx   context.Context
		dsn   *string
		query string
	}{
		{"nothing", context.Background(), nil, "select 1"},
		{"all empty", emptyFlagCtx, strPtr(""), "set query_tag=''; select 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := runQueryTag(t, tc.ctx, tc.dsn, tc.query)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tag, ok := queryTagOf(t, body); ok {
				t.Errorf("request carries queryTag %q, want the field absent", tag)
			}
		})
	}
}

func TestQueryTag_LengthLimit(t *testing.T) {
	// Each character is three bytes in UTF-8, so the limit is on characters.
	atLimit := strings.Repeat("标", maxQueryTagLength)
	body, err := runQueryTag(t, context.Background(), strPtr(atLimit), "select 1")
	if err != nil {
		t.Fatalf("tag of %d characters rejected: %v", maxQueryTagLength, err)
	}
	if tag, _ := queryTagOf(t, body); tag != atLimit {
		t.Errorf("queryTag was altered on the way out")
	}

	tooLong := atLimit + "标"
	sources := []struct {
		name  string
		ctx   context.Context
		dsn   *string
		query string
	}{
		{"dsn", context.Background(), strPtr(tooLong), "select 1"},
		{"prefix", context.Background(), nil, "set query_tag='" + tooLong + "'; select 1"},
		{"flag", WithDriverFlags(context.Background(), DriverFlags{queryTagParam: tooLong}), nil, "select 1"},
	}
	for _, src := range sources {
		t.Run(src.name, func(t *testing.T) {
			body, err := runQueryTag(t, src.ctx, src.dsn, src.query)
			if err == nil {
				t.Fatal("expected an error for a tag over the limit")
			}
			if !strings.Contains(err.Error(), "query_tag") {
				t.Errorf("error %q does not name query_tag", err)
			}
			if body != nil {
				t.Errorf("request was submitted despite the error")
			}
		})
	}
}

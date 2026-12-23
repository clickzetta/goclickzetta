package goclickzetta

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v12/arrow"
	"github.com/apache/arrow/go/v12/arrow/ipc"
	"github.com/valyala/fastjson"
)

type arrowMetadataMockClient struct {
	InternalClient
	body    []byte
	submits [][]byte
}

func (m *arrowMetadataMockClient) Post(_ context.Context, u *url.URL, _ map[string]string, body []byte, _ time.Duration) (*http.Response, error) {
	if u.Path != string(SubmitJobRequestPath) {
		return nil, &url.Error{Op: "Post", URL: u.Path, Err: http.ErrNotSupported}
	}
	m.submits = append(m.submits, append([]byte(nil), body...))
	response := m.body
	if response == nil {
		response = []byte(`{"status":{"state":"SUCCEED"}}`)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(response))}, nil
}

func parseArrowMetadataRequest(t *testing.T, body []byte) *fastjson.Value {
	t.Helper()
	value, err := fastjson.ParseBytes(body)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestArrowDictionaryMetadataIsSharedByTable(t *testing.T) {
	cache := &arrowColumnMetadataCache{}
	marked := arrowDescribeResponse(t, [][]interface{}{
		{"status", "string", ""},
		{"payload", "string", ""},
		{"\n# Column properties", "", ""},
		{"status", ` properties((("maybe_low_cardinality","true")))`, ""},
		{"payload", ` properties((("maybe_low_cardinality","false")))`, ""},
	})
	noMarks := arrowDescribeResponse(t, [][]interface{}{{"status", "string", ""}, {"payload", "string", ""}})
	first := &arrowMetadataMockClient{body: marked}
	second := &arrowMetadataMockClient{body: noMarks}
	newConn := func(mock InternalClient) *ClickzettaConn {
		conn := newTestConnWithRetries(mock, 1)
		conn.cfg.Schema = "public"
		conn.cfg.VirtualCluster = "vc"
		conn.arrowMetadata = cache
		enabled := "true"
		conn.cfg.Params["separate_params"] = &enabled
		conn.cfg.Params["arrow_dictionary"] = &enabled // ignored even if supplied
		return conn
	}
	conn1, conn2 := newConn(first), newConn(second)
	rows := make([][]interface{}, 256)
	for i := range rows {
		rows[i] = []interface{}{strings.Repeat("repeated value ", 8), strings.Repeat("another value ", 8)}
	}
	args := []driver.NamedValue{{Ordinal: 1, Value: rows}}
	insert := func(conn *ClickzettaConn, sql string) {
		t.Helper()
		if _, err := conn.ExecContext(context.Background(), sql, args); err != nil {
			t.Fatal(err)
		}
	}
	insert(conn1, "INSERT INTO `target` (`payload`, `status`) using arrow")
	insert(conn2, "INSERT INTO ws.public.target (Status, payload) USING ARROW")
	insert(conn2, "INSERT INTO other (status, payload) USING ARROW")
	insert(conn1, "INSERT INTO other (status, payload) USING ARROW")

	firstReqs := first.submits
	secondReqs := second.submits
	if len(firstReqs) != 3 || len(secondReqs) != 3 {
		t.Fatalf("expected one DESC and two INSERTs per client, got %d and %d requests", len(firstReqs), len(secondReqs))
	}
	checkDesc := func(req []byte, table string) {
		t.Helper()
		query := parseArrowMetadataRequest(t, req).GetArray("jobDesc", "sqlJob", "query")
		if len(query) != 1 || strings.TrimSpace(string(query[0].GetStringBytes())) !=
			"DESC EXTENDED `ws`.`public`.`"+table+"`\n;" {
			t.Fatalf("expected DESC EXTENDED for %s, got %v", table, query)
		}
	}
	checkDesc(firstReqs[0], "target")
	checkDesc(secondReqs[1], "other")
	checkArrowColumnTypes(t, firstReqs[1], arrow.STRING, arrow.DICTIONARY)
	checkArrowColumnTypes(t, secondReqs[0], arrow.DICTIONARY, arrow.STRING)
	checkArrowColumnTypes(t, secondReqs[2], arrow.STRING, arrow.STRING)
	checkArrowColumnTypes(t, firstReqs[2], arrow.STRING, arrow.STRING)
	query := parseArrowMetadataRequest(t, secondReqs[2]).GetArray("jobDesc", "sqlJob", "query")
	want := "INSERT INTO other (status, payload) USING ARROW\n;"
	if len(query) != 1 || string(query[0].GetStringBytes()) != want {
		t.Fatalf("unmarked table SQL = %v, want %q", query, want)
	}
}

func TestArrowInsertCommentReportsMixedAndFullFallback(t *testing.T) {
	const batchSize = 128
	mock := &arrowMetadataMockClient{}
	conn := newTestConnWithRetries(mock, 1)
	conn.cfg.Schema = "public"
	key := arrowMetadataKey{workspace: "ws", path: [3]string{"ws", "public", "target"}}
	conn.arrowMetadata = &arrowColumnMetadataCache{entries: map[arrowMetadataKey]*arrowMetadataEntry{
		key: {
			expires: time.Now().Add(time.Minute),
			marked:  map[string]struct{}{"status": {}, "trace id": {}},
		},
	}}
	enabled, size := "true", "128"
	conn.cfg.Params["separate_params"] = &enabled
	conn.cfg.Params["arrow_batch_size"] = &size

	rows := make([][]interface{}, 2*batchSize)
	repeated := strings.Repeat("a repetitive string ", 8)
	for i := range rows {
		unique := repeated + strconv.Itoa(i)
		status := repeated
		if i >= batchSize {
			status = unique
		}
		rows[i] = []interface{}{unique, status, repeated}
	}
	const insert = "INSERT INTO target (`trace id`, `Status`, unmarked) USING ARROW"
	if _, err := conn.ExecContext(context.Background(), insert, []driver.NamedValue{{Ordinal: 1, Value: rows}}); err != nil {
		t.Fatal(err)
	}
	submits := mock.submits
	if len(submits) != 1 {
		t.Fatalf("expected one INSERT and no metadata lookup, got %d submits", len(submits))
	}
	query := parseArrowMetadataRequest(t, submits[0]).GetArray("jobDesc", "sqlJob", "query")
	want := insert + "\n-- Arrow IPC: dictionary_columns=1; chunks=2; maybe_low_cardinality_plain=[\"trace id\":2/2, \"Status\":1/2]\n;"
	if len(query) != 1 || string(query[0].GetStringBytes()) != want {
		t.Fatalf("submitted SQL = %v, want %q", query, want)
	}
}

func TestArrowInsertCommentQuotesColumnNames(t *testing.T) {
	hints := arrowDictionaryHints{ordinals: []int{0}, columnNames: []string{"a\r\n*/b"}}
	const insert = "INSERT INTO target (col) USING ARROW"
	query := hints.annotateSQL(insert+"\n;", 1, []int{0})
	want := insert + "\n" + `-- Arrow IPC: dictionary_columns=0; chunks=1; maybe_low_cardinality_plain=["a\r\n*/b":1/1]` + "\n;"
	if query != want {
		t.Fatalf("unexpected comment or SQL: %q", query)
	}
}

func TestArrowDictionaryMetadataLookupForStringList(t *testing.T) {
	mock := &arrowMetadataMockClient{body: arrowDescribeResponse(t, [][]interface{}{
		{"tags", "array<string>", ""},
		{"\n# Column properties", "", ""},
		{"tags", ` properties((("maybe_low_cardinality","true")))`, ""},
	})}
	conn := newTestConnWithRetries(mock, 1)
	conn.cfg.Schema = "public"
	conn.arrowMetadata = &arrowColumnMetadataCache{}
	enabled := "true"
	conn.cfg.Params["separate_params"] = &enabled

	rows := make([][]interface{}, 128)
	rows[0] = []interface{}{nil}
	tags := []string{strings.Repeat("repeated tag ", 8)}
	for i := 1; i < len(rows); i++ {
		rows[i] = []interface{}{tags}
	}
	const insert = "INSERT INTO target (tags) USING ARROW"
	if _, err := conn.ExecContext(context.Background(), insert, []driver.NamedValue{{Ordinal: 1, Value: rows}}); err != nil {
		t.Fatal(err)
	}
	submits := mock.submits
	if len(submits) != 2 {
		t.Fatalf("expected one DESC and one INSERT, got %d submits", len(submits))
	}
	query := parseArrowMetadataRequest(t, submits[1]).GetArray("jobDesc", "sqlJob", "query")
	want := insert + "\n-- Arrow IPC: dictionary_columns=1; chunks=1; maybe_low_cardinality_plain=[]\n;"
	if len(query) != 1 || string(query[0].GetStringBytes()) != want {
		t.Fatalf("submitted SQL = %v, want %q", query, want)
	}
}

func arrowDescribeResponse(t *testing.T, rows [][]interface{}) []byte {
	t.Helper()
	schema, err := inferArrowBindingSchema(rows)
	if err != nil {
		t.Fatal(err)
	}
	chunks, _, err := convertBindingsToArrowBinary(rows, schema, len(rows), nil)
	if err != nil {
		t.Fatal(err)
	}
	response := httpResponseMessage{
		HttpResponseMessageStatus: httpResponseMessageStatus{State: "SUCCEED"},
		HttpResponseMessageResultSet: httpResponseMessageResultSet{
			MetaData: metaData{Fields: []field{
				{Name: "column_name", FieldType: fieldType{Category: STRING.String()}},
				{Name: "data_type", FieldType: fieldType{Category: STRING.String()}},
				{Name: "comment", FieldType: fieldType{Category: STRING.String()}},
			}},
			MemoryData: memoryData{Data: []string{base64.StdEncoding.EncodeToString(chunks[0])}},
		},
	}
	body, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func checkArrowColumnTypes(t *testing.T, req []byte, want ...arrow.Type) {
	t.Helper()
	inputs := parseArrowMetadataRequest(t, req).GetArray("jobDesc", "sqlJob", "binaryValues", "inputs")
	if len(inputs) != 1 {
		t.Fatalf("want one IPC stream, got %d", len(inputs))
	}
	reader, err := ipc.NewReader(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(inputs[0].GetStringBytes())))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatalf("expected a record batch: %v", reader.Err())
	}
	for i, typ := range want {
		if got := reader.Record().Column(i).DataType().ID(); got != typ {
			t.Errorf("column %d type = %v, want %v", i, got, typ)
		}
	}
}

func TestArrowMetadataCoalescesMisses(t *testing.T) {
	cache := &arrowColumnMetadataCache{}
	key := arrowMetadataKey{path: [3]string{"ws", "public", "target"}}
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	load := func(ctx context.Context, _ arrowMetadataKey) (map[string]struct{}, bool) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return map[string]struct{}{"status": {}}, true
		case <-ctx.Done():
			return nil, false
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok := cache.get(context.Background(), key, load)["status"]; !ok {
				t.Error("missing marked column")
			}
		}()
	}
	<-started
	close(release)
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("got %d metadata queries, want one", got)
	}
}

func TestArrowMetadataFailureIsCachedAndRefreshes(t *testing.T) {
	cache := &arrowColumnMetadataCache{}
	key := arrowMetadataKey{path: [3]string{"ws", "public", "target"}}
	calls := 0
	load := func(context.Context, arrowMetadataKey) (map[string]struct{}, bool) {
		calls++
		if calls == 1 {
			return nil, false
		}
		return map[string]struct{}{"status": {}}, true
	}
	ctx := context.Background()
	if cache.get(ctx, key, load) != nil || cache.get(ctx, key, load) != nil || calls != 1 {
		t.Fatalf("expected failed lookup to be cached, got %d queries", calls)
	}
	cache.entries[key].expires = time.Time{}
	if _, ok := cache.get(ctx, key, load)["status"]; !ok || calls != 2 {
		t.Fatalf("expected refreshed columns after expiry, got %d queries", calls)
	}
}

func TestMarkedArrowColumnsParsesOnlyActualPropertyPairs(t *testing.T) {
	rows := [][2]string{
		{"not_a_property", ` properties((("maybe_low_cardinality","true")))`},
		{"\n# Column properties", ""},
		{"fake", ` properties((("other",'("maybe_low_cardinality","true")')))`},
		{"real", ` properties((("other",'it\'s real'),("maybe_low_cardinality","true")))`},
		{"\n# Generated Columns", ""},
		{"not_a_property_either", ` properties((("maybe_low_cardinality","true")))`},
	}
	var properties arrowColumnProperties
	for _, row := range rows {
		if !properties.addRow(row[0], row[1], true) {
			t.Fatalf("expected valid row: %v", row)
		}
	}
	if _, real := properties.marked["real"]; !real || len(properties.marked) != 1 {
		t.Fatalf("unexpected marked columns: %v", properties.marked)
	}
}

func TestArrowMetadataCacheIsScopedToConnector(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != string(GetTokenPath) {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, `{"data":{"token":"test-token"}}`)
	}))
	defer server.Close()
	dsn := "test:test@http(" + strings.TrimPrefix(server.URL, "http://") + ")/public?workspace=ws&virtualCluster=vc&instance=test"
	open := func() driver.Connector {
		t.Helper()
		connector, err := (ClickzettaDriver{}).OpenConnector(dsn)
		if err != nil {
			t.Fatal(err)
		}
		return connector
	}
	connect := func(connector driver.Connector) *ClickzettaConn {
		t.Helper()
		conn, err := connector.Connect(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn.(*ClickzettaConn)
	}
	pool := open()
	a, b := connect(pool), connect(pool)
	c := connect(open())
	if a.arrowMetadata == nil || a.arrowMetadata != b.arrowMetadata || a.arrowMetadata == c.arrowMetadata {
		t.Fatal("expected metadata cache to be shared only within a pool")
	}
	a.SetCatalog("other")
	if got := b.GetCatalog(); got != "ws" {
		t.Fatalf("changing one connection's catalog changed another to %q", got)
	}
}

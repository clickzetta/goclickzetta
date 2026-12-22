package goclickzetta

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"net/url"
	"strings"
	"testing"
)

func TestQueryTagOnSubmit(t *testing.T) {
	const query = "SELECT 1"
	atLimit := strings.Repeat("标", 1000)
	tests := []struct {
		name      string
		dsnTag    string
		flagTag   string
		sql       string
		wantSQL   string
		wantTag   string
		wantError bool
	}{
		{name: "unset", sql: query, wantSQL: query},
		{name: "DSN", dsnTag: "daily + QA", sql: query, wantSQL: query, wantTag: "daily + QA"},
		{name: "SQL prefix", sql: "query_tag=daily;" + query, wantSQL: query, wantTag: "daily"},
		{name: "quoted SET prefix overrides DSN", dsnTag: "dsn", sql: `sEt QUERY_TAG = "a=b;c";` + query, wantSQL: query, wantTag: "a=b;c"},
		{name: "context overrides prefix and DSN", dsnTag: "dsn", flagTag: "flag", sql: "SET query_tag='prefix';" + query, wantSQL: query, wantTag: "flag"},
		{name: "empty flag keeps prefix", sql: "SET query_tag='prefix';" + query, wantSQL: query, wantTag: "prefix"},
		{name: "empty flag and prefix keep DSN", dsnTag: "dsn", sql: "SET query_tag='';" + query, wantSQL: query, wantTag: "dsn"},
		{name: "empty tag is omitted", sql: "query_tag=;" + query, wantSQL: query},
		{name: "standalone SET remains SQL", sql: "SET query_tag='daily'", wantSQL: "SET query_tag='daily'"},
		{name: "1000 Unicode characters", flagTag: atLimit, sql: query, wantSQL: query, wantTag: atLimit},
		{name: "1001 Unicode characters", flagTag: atLimit + "标", sql: query, wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := ParseDSN("u:p@http(localhost)/public?virtualCluster=vc&workspace=ws&instance=inst&query_tag=" + url.QueryEscape(tt.dsnTag))
			if err != nil {
				t.Fatal(err)
			}
			client := succeedingClient()
			conn := newTestConn(client)
			conn.cfg = cfg
			ctx := WithDriverFlags(context.Background(), DriverFlags{"query_tag": tt.flagTag})
			_, err = conn.ExecContext(ctx, tt.sql, nil)
			if tt.wantError {
				if err == nil || !strings.Contains(err.Error(), "query_tag is 1001 characters long") {
					t.Fatalf("ExecContext() error = %v, want query_tag length error", err)
				}
				if len(client.bodies) != 0 {
					t.Fatal("submitted a job with an oversized query_tag")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var request struct {
				JobDesc struct {
					QueryTag *string
					SQLJob   struct {
						Query     []string
						SQLConfig struct{ Hint map[string]interface{} }
					}
				}
			}
			if err := json.Unmarshal([]byte(client.lastBody(t)), &request); err != nil {
				t.Fatal(err)
			}
			tag := request.JobDesc.QueryTag
			if tt.wantTag == "" {
				if tag != nil {
					t.Errorf("jobDesc.queryTag = %q, want the field omitted", *tag)
				}
			} else if tag == nil {
				t.Error("jobDesc.queryTag is missing")
			} else if *tag != tt.wantTag {
				t.Errorf("jobDesc.queryTag = %q, want %q", *tag, tt.wantTag)
			}
			sqlJob := request.JobDesc.SQLJob
			if len(sqlJob.Query) != 1 || sqlJob.Query[0] != tt.wantSQL+"\n;" {
				t.Errorf("submitted SQL = %q, want %q", sqlJob.Query, tt.wantSQL+"\n;")
			}
			for key := range sqlJob.SQLConfig.Hint {
				if strings.Contains(strings.ToLower(key), "query_tag") {
					t.Errorf("query_tag leaked into SQL hints as %q", key)
				}
			}
			if got := sqlJob.SQLConfig.Hint["cz.sql.adhoc.default.format"]; got != "csv" {
				t.Errorf("result format = %v, want csv", got)
			}
		})
	}
}

func TestQueryTagOnPreparedQuery(t *testing.T) {
	client := succeedingClient()
	conn := newTestConn(client)
	stmt := &ClickzettaStmt{conn: conn, query: "SET query_tag='prefix';SELECT ?"}
	ctx := WithDriverFlags(context.Background(), DriverFlags{"query_tag": "prepared"})
	rows, err := stmt.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(42)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	body := client.lastBody(t)
	if !strings.Contains(body, `"queryTag":"prepared"`) || !strings.Contains(body, `"query":["SELECT 42\n;"]`) {
		t.Errorf("submitted request does not carry the context tag and bound query: %s", body)
	}
}

package goclickzetta

import (
	"context"
	"database/sql"
	"testing"
)

// Integration test, requires CZ_TEST_DSN.
// Run: CZ_TEST_DSN='...' go test -v -run TestQueryTagIntegration -timeout 120s

func TestQueryTagIntegration_SelectWithTag(t *testing.T) {
	dsn := skipIfNoDSN(t)
	db, err := sql.Open("clickzetta", dsn)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})

	cases := []struct {
		name  string
		ctx   context.Context
		query string
	}{
		{"prefix", context.Background(), "set query_tag='go_sdk_query_tag_it'; select 1"},
		{"driver flag", WithDriverFlags(context.Background(), DriverFlags{queryTagParam: "go_sdk_query_tag_it"}), "select 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got int64
			if err := db.QueryRowContext(tc.ctx, tc.query).Scan(&got); err != nil {
				t.Fatalf("query with tag failed: %v", err)
			}
			if got != 1 {
				t.Errorf("select 1 returned %d", got)
			}
		})
	}
}

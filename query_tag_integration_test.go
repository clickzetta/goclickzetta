package goclickzetta

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestQueryTagIntegration(t *testing.T) {
	lookupConfig := integrationConfig(t)
	delete(lookupConfig.Params, queryTagParam)

	for _, source := range []string{"dsn", "prefix", "context"} {
		t.Run(source, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			tag := "go_csv_query_tag_" + uuid.NewString()
			cfg := integrationConfig(t)
			delete(cfg.Params, queryTagParam)
			// A constant SELECT can use the fast path and leave no job history.
			query := "SELECT COUNT(*) FROM information_schema.tables"
			switch source {
			case "dsn":
				cfg.Params[queryTagParam] = &tag
			case "prefix":
				query = fmt.Sprintf("SET query_tag='%s'; %s", tag, query)
			case "context":
				ctx = WithDriverFlags(ctx, DriverFlags{queryTagParam: tag})
			}
			db := sql.OpenDB(NewConnector(ClickzettaDriver{}, cfg))
			t.Cleanup(func() { _ = db.Close() })
			var got int64
			if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil {
				t.Fatalf("execute tagged SELECT: %v", err)
			}
			if got < 0 {
				t.Fatalf("table count = %d, want a nonnegative count", got)
			}

			// Use a separate connection and context so the lookup has no tag.
			lookup := sql.OpenDB(NewConnector(ClickzettaDriver{}, lookupConfig))
			t.Cleanup(func() { _ = lookup.Close() })
			lookupCtx, cancelLookup := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelLookup()
			statement := fmt.Sprintf("SHOW JOBS WHERE query_tag='%s' LIMIT 1", tag)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				rows, err := lookup.QueryContext(lookupCtx, statement)
				if err != nil {
					t.Fatalf("look up job with tag %q: %v", tag, err)
				}
				found := rows.Next()
				rowErr := rows.Err()
				closeErr := rows.Close()
				if rowErr != nil {
					t.Fatalf("read job history: %v", rowErr)
				}
				if closeErr != nil {
					t.Fatalf("close job history rows: %v", closeErr)
				}
				if found {
					return
				}
				select {
				case <-lookupCtx.Done():
					t.Fatalf("job with tag %q did not appear in job history: %v", tag, lookupCtx.Err())
				case <-ticker.C:
				}
			}
		})
	}
}

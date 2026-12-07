package goclickzetta

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

func TestArrowBindingsBatchSize(t *testing.T) {
	cases := []struct {
		name      string
		batchSize string
		wantRows  []int64
	}{
		{name: "default", wantRows: []int64{10000, 2000}},
		{name: "configured", batchSize: "5000", wantRows: []int64{5000, 5000, 2000}},
		{name: "larger_than_input", batchSize: strconv.Itoa(math.MaxInt), wantRows: []int64{12000}},
		{name: "zero", batchSize: "0"},
		{name: "negative", batchSize: "-1"},
		{name: "invalid", batchSize: "invalid"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			checkArrowBindingsBatchSize(t, testCase.batchSize, testCase.wantRows)
		})
	}
}

func checkArrowBindingsBatchSize(t *testing.T, batchSize string, wantRowsPerBatch []int64) {
	t.Helper()
	const insert = "INSERT INTO target (id) USING ARROW"
	submissions := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != string(SubmitJobRequestPath) || request.Method != http.MethodPost {
			http.NotFound(response, request)
			return
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read submit request: %v", err)
			response.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case submissions <- body:
		default:
			t.Error("received more than one submit request")
		}
		_, _ = io.WriteString(response, `{"status":{"state":"SUCCEED"}}`)
	}))
	defer server.Close()

	enabled, attempts := "true", "1"
	params := map[string]*string{"separate_params": &enabled, "sdk.query.max.retries": &attempts}
	if batchSize != "" {
		params["arrow_batch_size"] = &batchSize
	}
	db := sql.OpenDB(NewConnector(ClickzettaDriver{}, Config{
		Service: server.URL,
		Token:   "unused-by-test-server",
		Params:  params,
	}))
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := db.ExecContext(ctx, insert, makeArrowBindingRows(12000))
	if wantRowsPerBatch == nil {
		if err == nil || !strings.Contains(err.Error(), "invalid arrow_batch_size") {
			t.Fatalf("exec error = %v, want invalid arrow_batch_size", err)
		}
		select {
		case <-submissions:
			t.Fatal("submitted an INSERT with an invalid batch size")
		default:
		}
		return
	}
	if err != nil {
		t.Fatalf("exec Arrow insert: %v", err)
	}

	var job struct {
		JobDesc struct {
			SQLJob struct {
				Query        []string
				BinaryValues struct{ Inputs [][]byte }
			}
		}
	}
	select {
	case body := <-submissions:
		if err := json.Unmarshal(body, &job); err != nil {
			t.Fatalf("decode submit request: %v", err)
		}
	default:
		t.Fatal("no submit request received")
	}
	query := job.JobDesc.SQLJob.Query
	if len(query) != 1 || query[0] != insert+"\n;" {
		t.Fatalf("submitted SQL = %q, want %q", query, insert+"\n;")
	}
	inputs := job.JobDesc.SQLJob.BinaryValues.Inputs
	if len(inputs) != len(wantRowsPerBatch) {
		t.Fatalf("got %d Arrow inputs, want %d", len(inputs), len(wantRowsPerBatch))
	}
	wantValue := int64(0)
	for batchIndex, wantRows := range wantRowsPerBatch {
		payload := bytes.NewReader(inputs[batchIndex])
		reader, err := ipc.NewReader(payload)
		if err != nil {
			t.Fatalf("open Arrow stream %d: %v", batchIndex, err)
		}
		defer reader.Release()
		if !reader.Next() {
			t.Fatalf("missing batch %d: %v", batchIndex, reader.Err())
		}
		record := reader.Record()
		if record.NumCols() != 1 || record.NumRows() != wantRows {
			t.Fatalf("batch %d has %d columns and %d rows, want 1 column and %d rows", batchIndex, record.NumCols(), record.NumRows(), wantRows)
		}
		column, ok := record.Column(0).(*array.Int64)
		if !ok {
			t.Fatalf("batch %d column type = %T, want *array.Int64", batchIndex, record.Column(0))
		}
		for row := 0; row < column.Len(); row++ {
			if column.IsNull(row) || column.Value(row) != wantValue {
				t.Fatalf("batch %d row %d = %v, want %d", batchIndex, row, column.ValueStr(row), wantValue)
			}
			wantValue++
		}
		if reader.Next() || reader.Err() != nil || payload.Len() != 0 {
			t.Fatalf("expected one batch per input, trailing bytes = %d, error = %v", payload.Len(), reader.Err())
		}
	}
}

func TestArrowBindingsBatchSizeIntegration(t *testing.T) {
	cfg, err := ParseDSN(getTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	enabled, batchSize := "true", "5000"
	cfg.Params["separate_params"] = &enabled
	cfg.Params["arrow_batch_size"] = &batchSize
	db := sql.OpenDB(NewConnector(ClickzettaDriver{}, *cfg))
	t.Cleanup(func() { db.Close() })

	const rowCount = 12000
	table := fmt.Sprintf("goclickzetta_arrow_bindings_it_%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := db.ExecContext(ctx, "CREATE TABLE "+table+" (id BIGINT)"); err != nil {
		t.Fatalf("create integration test table: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, err := db.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS "+table); err != nil {
			t.Errorf("drop integration test table %s: %v", table, err)
		}
	})
	if _, err := db.ExecContext(ctx, "INSERT INTO "+table+" (id) USING ARROW", makeArrowBindingRows(rowCount)); err != nil {
		t.Fatalf("exec Arrow insert: %v", err)
	}
	rows, err := db.QueryContext(ctx, "SELECT id FROM "+table+" ORDER BY id")
	if err != nil {
		t.Fatalf("query integration test rows: %v", err)
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var value int64
		if err := rows.Scan(&value); err != nil {
			t.Fatalf("scan row %d: %v", count, err)
		}
		if value != count {
			t.Fatalf("row %d = %d, want %d", count, value, count)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != rowCount {
		t.Fatalf("read %d rows, want %d", count, rowCount)
	}
}

func makeArrowBindingRows(count int) [][]interface{} {
	rows := make([][]interface{}, count)
	for index := range rows {
		rows[index] = []interface{}{int64(index)}
	}
	return rows
}

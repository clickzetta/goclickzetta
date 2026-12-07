package goclickzetta

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v12/arrow/array"
	"github.com/apache/arrow/go/v12/arrow/ipc"
	"github.com/valyala/fastjson"
)

func TestArrowBindingsBatchSize(t *testing.T) {
	rows := make([][]interface{}, 12000)
	for index := range rows {
		rows[index] = []interface{}{int64(index)}
	}
	for _, tc := range []struct {
		name  string
		size  string
		wants []int64
	}{
		{"default", "", []int64{10000, 2000}},
		{"configured", "5000", []int64{5000, 5000, 2000}},
		{"larger_than_input", strconv.Itoa(math.MaxInt), []int64{12000}},
		{"zero", "0", nil},
		{"negative", "-1", nil},
		{"invalid", "invalid", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &capturingMockClient{postResponses: []mockResponse{{body: []byte(`{"status":{"state":"SUCCEED"}}`)}}}
			conn := newTestConnWithRetries(mock, 1)
			enabled := "true"
			conn.cfg.Params["separate_params"] = &enabled
			if tc.size != "" {
				conn.cfg.Params["arrow_batch_size"] = &tc.size
			}
			_, err := conn.ExecContext(context.Background(), "INSERT INTO target (id) USING ARROW", []driver.NamedValue{{Ordinal: 1, Value: rows}})
			if tc.wants == nil {
				if err == nil || !strings.Contains(err.Error(), "invalid arrow_batch_size") || mock.lastBody != nil {
					t.Fatalf("invalid size got error %v and %d submits", err, mock.callIndex)
				}
				return
			}
			if err != nil || mock.callIndex != 1 {
				t.Fatalf("expected one successful submit, got error %v and %d submits", err, mock.callIndex)
			}
			request, err := fastjson.ParseBytes(mock.lastBody)
			if err != nil {
				t.Fatal(err)
			}
			inputs := request.GetArray("jobDesc", "sqlJob", "binaryValues", "inputs")
			if len(inputs) != len(tc.wants) {
				t.Fatalf("got %d inputs, want %d", len(inputs), len(tc.wants))
			}
			var offset int64
			for index, input := range inputs {
				payload, err := base64.StdEncoding.DecodeString(string(input.GetStringBytes()))
				if err != nil {
					t.Fatal(err)
				}
				checkArrowBindingBatch(t, payload, offset, tc.wants[index])
				offset += tc.wants[index]
			}
		})
	}
}

func checkArrowBindingBatch(t *testing.T, payload []byte, offset, wantRows int64) {
	t.Helper()
	reader, err := ipc.NewReader(bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() || reader.Record().NumRows() != wantRows {
		t.Fatalf("expected batch at offset %d with %d rows, reader error: %v", offset, wantRows, reader.Err())
	}
	column, ok := reader.Record().Column(0).(*array.Int64)
	if !ok {
		t.Fatal("expected an int64 column")
	}
	for index := 0; index < column.Len(); index++ {
		if want := offset + int64(index); column.IsNull(index) || column.Value(index) != want {
			t.Fatalf("row %d = %d, want %d", index, column.Value(index), want)
		}
	}
	if reader.Next() || reader.Err() != nil {
		t.Fatalf("expected one batch per input, reader error: %v", reader.Err())
	}
}

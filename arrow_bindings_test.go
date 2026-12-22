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

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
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
			mock := &recordingMockClient{}
			conn := newTestConnWithRetries(mock, 1)
			enabled := "true"
			conn.cfg.Params["separate_params"] = &enabled
			if tc.size != "" {
				conn.cfg.Params["arrow_batch_size"] = &tc.size
			}
			_, err := conn.ExecContext(context.Background(), "INSERT INTO target (id) USING ARROW", []driver.NamedValue{{Ordinal: 1, Value: rows}})
			submits := mock.requestsTo(string(SubmitJobRequestPath))
			if tc.wants == nil {
				if err == nil || !strings.Contains(err.Error(), "invalid arrow_batch_size") || len(submits) != 0 {
					t.Fatalf("invalid size got error %v and %d submits", err, len(submits))
				}
				return
			}
			if err != nil || len(submits) != 1 {
				t.Fatalf("expected one successful submit, got error %v and %d submits", err, len(submits))
			}
			inputs := parseRequest(t, submits[0].body).GetArray("jobDesc", "sqlJob", "binaryValues", "inputs")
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
			t.Fatalf("row %d = %s, want %d", index, column.ValueStr(index), want)
		}
	}
	if reader.Next() || reader.Err() != nil {
		t.Fatalf("expected one batch per input, reader error: %v", reader.Err())
	}
}

func TestArrowBindingsAdaptiveDictionary(t *testing.T) {
	const batchSize = 2048
	rows := make([][]interface{}, 2*batchSize)
	for i := range rows {
		value := strings.Repeat("parameter data ", 16) + strconv.Itoa(i)
		if i < batchSize {
			value = strings.Repeat("parameter data ", 16) + strconv.Itoa(i%8)
		}
		var str, list interface{} = value, []interface{}{value, nil, value}
		if i%17 == 1 {
			str = nil
		}
		if i%19 == 1 {
			list = nil
		}
		rows[i] = []interface{}{str, list, strconv.Itoa(i)}
	}
	bindings := []driver.NamedValue{{Ordinal: 1, Value: rows}}
	plain, err := convertBindingsToArrowBinary(bindings, batchSize, false)
	if err != nil {
		t.Fatal(err)
	}
	adaptive, err := convertBindingsToArrowBinary(bindings, batchSize, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(plain) != 2 || len(adaptive) != 2 {
		t.Fatalf("want two independent streams; got %d plain and %d adaptive", len(plain), len(adaptive))
	}
	if !bytes.Equal(adaptive[1], plain[1]) {
		t.Fatal("expected plain IPC for high cardinality")
	}
	for i, payload := range adaptive {
		checkDictionaryBindingBatch(t, payload, rows[i*batchSize:(i+1)*batchSize], i == 0)
	}
}

func TestArrowBindingsDictionaryUsesRawCostBeforeCompression(t *testing.T) {
	const rowCount = 64
	value := strings.Repeat("x", 32)
	rows := make([][]interface{}, rowCount)
	for i := range rows {
		rows[i] = []interface{}{value}
	}
	bindings := []driver.NamedValue{{Ordinal: 1, Value: rows}}
	plain, err := convertBindingsToArrowBinary(bindings, rowCount, false)
	if err != nil {
		t.Fatal(err)
	}
	adaptive, err := convertBindingsToArrowBinary(bindings, rowCount, true)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := ipc.NewReader(bytes.NewReader(adaptive[0]))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() || reader.Record().Column(0).DataType().ID() != arrow.DICTIONARY {
		t.Fatalf("expected the raw-cost decision to select a dictionary: %v", reader.Err())
	}
	// Plain ZSTD compresses this fixture well enough that the extra dictionary
	// IPC message costs more, even though the uncompressed buffers are smaller.
	if len(adaptive[0]) <= len(plain[0]) {
		t.Fatalf("expected the fixture's dictionary IPC (%d bytes) to exceed plain IPC (%d bytes)", len(adaptive[0]), len(plain[0]))
	}
}

func checkDictionaryBindingBatch(t *testing.T, payload []byte, rows [][]interface{}, encoded bool) {
	t.Helper()
	reader, err := ipc.NewReader(bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatalf("cannot read Arrow record: %v", reader.Err())
	}
	record := reader.Record()
	list, ok := record.Column(1).(*array.List)
	if !ok || record.NumRows() != int64(len(rows)) {
		t.Fatal("expected the original list column and row count")
	}
	for _, col := range []arrow.Array{record.Column(0), list.ListValues()} {
		if (col.DataType().ID() == arrow.DICTIONARY) != encoded {
			t.Fatalf("unexpected encoding: %s", col.DataType())
		}
	}
	if record.Column(2).DataType().ID() != arrow.STRING {
		t.Fatal("unique strings must remain plain")
	}
	listType := record.Schema().Field(1).Type.(*arrow.ListType)
	if id, ok := listType.ElemField().Metadata.GetValue("PARQUET:field_id"); !ok || id != "3" {
		t.Fatalf("lost list element field ID: %q", id)
	}
	checkValue := func(col arrow.Array, i int, want interface{}) {
		t.Helper()
		if col.IsNull(i) != (want == nil) || want != nil && col.ValueStr(i) != want.(string) {
			t.Fatalf("unexpected value at row or element %d", i)
		}
	}
	for i, row := range rows {
		checkValue(record.Column(0), i, row[0])
		checkValue(record.Column(2), i, row[2])
		if list.IsNull(i) != (row[1] == nil) {
			t.Fatalf("unexpected list validity at row %d", i)
		}
		if row[1] != nil {
			start, end := list.ValueOffsets(i)
			want := row[1].([]interface{})
			if end-start != int64(len(want)) {
				t.Fatalf("wrong list length at row %d", i)
			}
			for j, value := range want {
				checkValue(list.ListValues(), int(start)+j, value)
			}
		}
	}
	if reader.Next() || reader.Err() != nil {
		t.Fatalf("expected one batch per input, reader error: %v", reader.Err())
	}
}

func TestArrowBindingDictionaryIndexWidth(t *testing.T) {
	for _, tc := range []struct {
		ndv  int
		want arrow.Type
	}{
		{128, arrow.INT8},
		{129, arrow.INT16},
	} {
		t.Run(strconv.Itoa(tc.ndv), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			builder := array.NewStringBuilder(mem)
			defer builder.Release()
			for i := 0; i < 2048; i++ {
				builder.Append(strings.Repeat("value ", 8) + strconv.Itoa(i%tc.ndv))
			}
			col := builder.NewArray().(*array.String)
			defer col.Release()
			encoded := dictionaryBindingStrings(col, mem)
			if encoded == nil {
				t.Fatal("expected dictionary encoding")
			}
			defer encoded.Release()
			if got := encoded.Indices().DataType().ID(); got != tc.want {
				t.Fatalf("index type = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestArrowBindingDictionaryUsesByteCostForSkew(t *testing.T) {
	const rows = 2048
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	builder := array.NewStringBuilder(mem)
	defer builder.Release()
	long := strings.Repeat("repeated value ", 64)
	for i := 0; i < rows; i++ {
		if i%4 == 0 {
			builder.Append(long)
		} else {
			builder.Append(strconv.Itoa(i))
		}
	}
	col := builder.NewArray().(*array.String)
	defer col.Release()
	encoded := dictionaryBindingStrings(col, mem)
	if encoded == nil {
		t.Fatal("expected dictionary candidate despite most strings being unique")
	}
	defer encoded.Release()
	if got, want := encoded.Dictionary().Len(), 3*rows/4+1; got != want {
		t.Fatalf("dictionary length = %d, want %d", got, want)
	}
}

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

	"github.com/apache/arrow/go/v12/arrow"
	"github.com/apache/arrow/go/v12/arrow/array"
	"github.com/apache/arrow/go/v12/arrow/ipc"
	"github.com/apache/arrow/go/v12/arrow/memory"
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

func TestArrowBindingsAdaptiveDictionary(t *testing.T) {
	const batchSize = 2048
	prefix := strings.Repeat("parameter data ", 16)
	rows := make([][]interface{}, 2*batchSize)
	for i := range rows {
		value := prefix + strconv.Itoa(i)
		lastElement := value + "/other"
		if i < batchSize {
			value = prefix + strconv.Itoa(i%8)
			lastElement = value
		}
		rows[i] = arrowDictionaryTestRow(i, value, lastElement)
	}
	schema, err := inferArrowBindingSchema(rows)
	if err != nil {
		t.Fatal(err)
	}
	adaptive, counts, err := convertBindingsToArrowBinary(rows, schema, batchSize, []int{0, 1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(adaptive) != 2 {
		t.Fatalf("got %d streams, want two independent streams", len(adaptive))
	}
	if counts[0] != 1 || counts[1] != 1 || counts[2] != 0 {
		t.Fatalf("dictionary chunk counts = %v, want [1 1 0]", counts)
	}
	checkDictionaryBindingBatch(t, adaptive[0], rows[:batchSize], arrow.DICTIONARY, arrow.DICTIONARY)
	checkDictionaryBindingBatch(t, adaptive[1], rows[batchSize:], arrow.STRING, arrow.STRING)
}

func TestArrowBindingsDictionaryUsesRawCostBeforeCompression(t *testing.T) {
	const rowCount = 2048
	prefix := strings.Repeat("parameter data ", 16)
	rows := make([][]interface{}, rowCount)
	for i := range rows {
		row := rowCount + i
		value := prefix + strconv.Itoa(row)
		// Only the list repeats each distinct value. Plain ZSTD can compress
		// those neighboring repeats cheaply even without a dictionary.
		rows[i] = arrowDictionaryTestRow(row, value, value)
	}
	schema, err := inferArrowBindingSchema(rows)
	if err != nil {
		t.Fatal(err)
	}
	adaptive, counts, err := convertBindingsToArrowBinary(rows, schema, rowCount, []int{0, 1, 2})
	if err != nil {
		t.Fatal(err)
	}
	// The exact ZSTD sizes are codec-version dependent. The byte-cost
	// decision must still keep the list dictionary and reject the scalar.
	if len(adaptive) != 1 || counts[0] != 0 || counts[1] != 1 || counts[2] != 0 {
		t.Fatalf("got %d streams with dictionary counts %v, want one stream with [0 1 0]", len(adaptive), counts)
	}
	checkDictionaryBindingBatch(t, adaptive[0], rows, arrow.STRING, arrow.DICTIONARY)
}

func arrowDictionaryTestRow(i int, value, lastElement string) []interface{} {
	var str, list interface{} = value, []interface{}{value, nil, lastElement}
	if i%17 == 1 {
		str = nil
	}
	if i%19 == 1 {
		list = nil
	}
	return []interface{}{str, list, strconv.Itoa(i)}
}

func checkDictionaryBindingBatch(t *testing.T, payload []byte, rows [][]interface{}, scalarType, listElementType arrow.Type) {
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
	if got := record.Column(0).DataType().ID(); got != scalarType {
		t.Fatalf("scalar type = %v, want %v", got, scalarType)
	}
	if got := list.ListValues().DataType().ID(); got != listElementType {
		t.Fatalf("list element type = %v, want %v", got, listElementType)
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

func TestArrowBindingDictionaryReusesPreferredSchema(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		makeFieldWithID("value", arrow.BinaryTypes.String, true, 1),
	}, nil)
	plan := planArrowBindings(schema, []int{0})
	for _, ndv := range []int{8, 129} {
		t.Run(strconv.Itoa(ndv), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			rows := make([][]interface{}, 2048)
			for i := range rows {
				rows[i] = []interface{}{strings.Repeat("value ", 8) + strconv.Itoa(i%ndv)}
			}
			record := buildArrowBindingRecord(rows, plan, mem)
			defer record.Release()
			if record.Schema() != plan.preferred {
				t.Fatal("fitting dictionary column should keep the preferred schema")
			}
			encoded, ok := record.Column(0).(*array.Dictionary)
			if !ok || encoded.Indices().DataType().ID() != arrow.INT16 || encoded.Dictionary().Len() != ndv {
				t.Fatal("expected a dictionary with fixed int16 indices")
			}
		})
	}
}

func TestArrowBindingDictionaryFallbackChangesOnlyThatField(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	item := makeFieldWithID("item", arrow.BinaryTypes.String, true, 3)
	schema := arrow.NewSchema([]arrow.Field{
		makeFieldWithID("scalar", arrow.BinaryTypes.String, true, 1),
		makeFieldWithID("list", arrow.ListOfField(item), true, 2),
		makeFieldWithID("unmarked", arrow.BinaryTypes.String, true, 4),
	}, nil)
	plan := planArrowBindings(schema, []int{0, 1})
	rows := make([][]interface{}, 256)
	long := strings.Repeat("repeated value ", 8)
	for i := range rows {
		value := long + strconv.Itoa(i)
		rows[i] = []interface{}{long, []string{value, value + "/other"}, long}
	}
	rows[0][1] = []interface{}{nil, "first"}
	rows[1][1] = nil
	rows[2][1] = []string{}
	record := buildArrowBindingRecord(rows, plan, mem)
	defer record.Release()
	if record.Schema() == plan.preferred || record.Schema() == plan.plain {
		t.Fatal("only the list should fall back, so this chunk needs a mixed schema")
	}
	if schema.Field(0).Type.ID() != arrow.STRING ||
		schema.Field(1).Type.(*arrow.ListType).Elem().ID() != arrow.STRING ||
		plan.preferred.Field(1).Type.(*arrow.ListType).Elem().ID() != arrow.DICTIONARY {
		t.Fatal("building a mixed schema changed a shared schema")
	}
	list, ok := record.Column(1).(*array.List)
	if !ok || list.ListValues().DataType().ID() != arrow.STRING ||
		record.Column(0).DataType().ID() != arrow.DICTIONARY || record.Column(2).DataType().ID() != arrow.STRING {
		t.Fatal("unexpected physical columns after fallback")
	}
	if id, ok := record.Schema().Field(1).Type.(*arrow.ListType).ElemField().Metadata.GetValue("PARQUET:field_id"); !ok || id != "3" {
		t.Fatal("lost the list element field metadata on fallback")
	}
	if !list.IsNull(1) || list.IsNull(2) || list.ListValues().ValueStr(1) != "first" || !list.ListValues().IsNull(0) {
		t.Fatal("fallback changed null, empty, or nullable-element lists")
	}
	if start, end := list.ValueOffsets(2); start != end {
		t.Fatal("the empty list gained elements")
	}
	for i, row := range rows[3:] {
		start, end := list.ValueOffsets(i + 3)
		values := row[1].([]string)
		if end-start != 2 || list.ListValues().ValueStr(int(start)) != values[0] ||
			list.ListValues().ValueStr(int(start+1)) != values[1] {
			t.Fatalf("fallback changed row %d", i+3)
		}
	}
}

func TestArrowBindingDictionaryUsesByteCostForSkew(t *testing.T) {
	const rowCount = 2048
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema := arrow.NewSchema([]arrow.Field{
		makeFieldWithID("value", arrow.BinaryTypes.String, true, 1),
	}, nil)
	rows := make([][]interface{}, rowCount)
	long := strings.Repeat("repeated value ", 64)
	for i := range rows {
		if i >= 3*rowCount/4 {
			rows[i] = []interface{}{long}
		} else {
			rows[i] = []interface{}{strconv.Itoa(i)}
		}
	}
	record := buildArrowBindingRecord(rows, planArrowBindings(schema, []int{0}), mem)
	defer record.Release()
	encoded, ok := record.Column(0).(*array.Dictionary)
	if !ok {
		t.Fatal("expected dictionary encoding despite unique strings in the prefix")
	}
	if got, want := encoded.Dictionary().Len(), 3*rowCount/4+1; got != want {
		t.Fatalf("dictionary length = %d, want %d", got, want)
	}
}

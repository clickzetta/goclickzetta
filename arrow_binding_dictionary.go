package goclickzetta

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Each binding chunk is a separate stream, so its physical dictionary types
// can differ from other chunks without changing the logical SQL schema.
func dictionaryBindingRecord(record arrow.Record, mem memory.Allocator) arrow.Record {
	var columns []arrow.Array
	var fields []arrow.Field
	for i, column := range record.Columns() {
		field := record.Schema().Field(i)
		encoded := dictionaryBindingColumn(column, field, mem)
		if encoded == nil {
			continue
		}
		if columns == nil {
			columns = append([]arrow.Array(nil), record.Columns()...)
			fields = append([]arrow.Field(nil), record.Schema().Fields()...)
		}
		defer encoded.Release()
		columns[i] = encoded
		fields[i].Type = encoded.DataType()
	}
	if columns == nil {
		return nil
	}
	metadata := record.Schema().Metadata()
	return array.NewRecord(arrow.NewSchema(fields, &metadata), columns, record.NumRows())
}

func dictionaryBindingColumn(column arrow.Array, field arrow.Field, mem memory.Allocator) arrow.Array {
	switch col := column.(type) {
	case *array.String:
		if encoded := dictionaryBindingStrings(col, mem); encoded != nil {
			return encoded
		}
	case *array.List:
		values, ok := col.ListValues().(*array.String)
		if !ok {
			return nil
		}
		encoded := dictionaryBindingStrings(values, mem)
		if encoded == nil {
			return nil
		}
		defer encoded.Release()

		// Preserve the list's offsets, validity and element field metadata.
		elem := field.Type.(*arrow.ListType).ElemField()
		elem.Type = encoded.DataType()
		data := col.Data()
		list := array.NewData(arrow.ListOfField(elem), col.Len(), data.Buffers(),
			[]arrow.ArrayData{encoded.Data()}, col.NullN(), data.Offset())
		defer list.Release()
		return array.NewListData(list)
	}
	return nil
}

func dictionaryBindingStrings(col *array.String, mem memory.Allocator) *array.Dictionary {
	const minValues = 64
	const minRepeatedBytes = 1024
	n := col.Len()
	valueBytes := int64(len(col.ValueBytes()))
	if n < minValues || col.NullN() == n || valueBytes < minRepeatedBytes {
		return nil
	}

	// Validity is unchanged. Compare uncompressed Arrow buffer costs and
	// require a material reduction before selecting dictionary encoding.
	plainBytes := valueBytes + 4*(int64(n)+1)
	maxDictBytes := plainBytes - (plainBytes+3)/4
	const maxDistinct = 1 << 15 // Bound the probe and use at most int16 IDs.
	ids := make(map[string]int16)
	var distinct []string
	var uniqueBytes int64
	indexWidth := int64(1)
	for i := 0; i < n; i++ {
		if col.IsNull(i) {
			continue
		}
		value := col.Value(i)
		if _, ok := ids[value]; !ok {
			if len(distinct) == maxDistinct {
				return nil
			}
			ids[value] = int16(len(distinct))
			distinct = append(distinct, value)
			uniqueBytes += int64(len(value))
			if len(distinct) > 1<<7 {
				indexWidth = 2
			}
			// Use byte cost, not a distinct/row ratio: a few long repeated
			// strings can dominate even a mostly unique column. This is a
			// lower bound since the dictionary can only grow.
			dictBytes := uniqueBytes + 4*(int64(len(distinct))+1) + int64(n)*indexWidth
			if valueBytes-uniqueBytes < minRepeatedBytes || dictBytes > maxDictBytes {
				return nil
			}
		}
	}

	values := array.NewStringBuilder(mem)
	defer values.Release()
	values.AppendValues(distinct, nil)
	dict := values.NewArray()
	defer dict.Release()

	var indices array.Builder
	var appendIndex func(int16)
	if indexWidth == 1 {
		builder := array.NewInt8Builder(mem)
		indices = builder
		appendIndex = func(id int16) { builder.Append(int8(id)) }
	} else {
		builder := array.NewInt16Builder(mem)
		indices = builder
		appendIndex = builder.Append
	}
	defer indices.Release()
	indices.Reserve(n)
	for i := 0; i < n; i++ {
		if col.IsNull(i) {
			indices.AppendNull()
		} else {
			appendIndex(ids[col.Value(i)])
		}
	}
	index := indices.NewArray()
	defer index.Release()
	return array.NewDictionaryArray(&arrow.DictionaryType{
		IndexType: index.DataType(),
		ValueType: dict.DataType(),
	}, index, dict)
}

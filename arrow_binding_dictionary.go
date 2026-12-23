package goclickzetta

import (
	"github.com/apache/arrow/go/v12/arrow"
	"github.com/apache/arrow/go/v12/arrow/array"
	"github.com/apache/arrow/go/v12/arrow/bitutil"
	"github.com/apache/arrow/go/v12/arrow/memory"
)

const (
	minDictionaryPositions = 64
	minRepeatedStringBytes = 1024
	maxDictionaryEntries   = 1 << 15
	dictionaryIndexBytes   = 2
)

type bindingDictionaryField struct {
	ordinal int
	list    bool
}

// Both schemas are immutable and shared by all chunks of one INSERT. A chunk
// only needs a new schema if it keeps some, but not all, of the hinted fields.
type arrowBindingPlan struct {
	plain, preferred *arrow.Schema
	dictionaries     []bindingDictionaryField
}

func isArrowBindingDictionaryType(typ arrow.DataType) bool {
	if list, ok := typ.(*arrow.ListType); ok {
		typ = list.Elem()
	}
	return typ.ID() == arrow.STRING
}

func hasArrowBindingDictionaryCandidate(schema *arrow.Schema) bool {
	for _, field := range schema.Fields() {
		if isArrowBindingDictionaryType(field.Type) {
			return true
		}
	}
	return false
}

func planArrowBindings(plain *arrow.Schema, hints []int) arrowBindingPlan {
	plan := arrowBindingPlan{plain: plain, preferred: plain}
	var fields []arrow.Field
	for _, i := range hints {
		field := plain.Field(i)
		if !isArrowBindingDictionaryType(field.Type) {
			continue
		}
		// Keep the index type fixed so that fitting columns can keep the
		// preferred schema even if cardinality grows past the int8 range.
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}
		spec := bindingDictionaryField{ordinal: i}
		if typ, ok := field.Type.(*arrow.ListType); ok {
			elem := typ.ElemField()
			spec.list = true
			elem.Type = dictType
			field.Type = arrow.ListOfField(elem)
		} else {
			field.Type = dictType
		}
		if fields == nil {
			// Arrow v12 returns the backing slice from Fields(); keep plain immutable.
			fields = append([]arrow.Field(nil), plain.Fields()...)
		}
		fields[i] = field
		plan.dictionaries = append(plan.dictionaries, spec)
	}
	if fields != nil {
		metadata := plain.Metadata()
		plan.preferred = arrow.NewSchema(fields, &metadata)
	}
	return plan
}

// Measure only the hinted column's uncompressed string bytes and positions.
// No plain Arrow buffers are built. Knowing the whole chunk's cost lets us
// stop as soon as even the best possible dictionary would not fit.
func (f bindingDictionaryField) start(rows [][]interface{}, mem memory.Allocator) *bindingDictionaryTrial {
	var positions int
	var valueBytes int64
	for _, row := range rows {
		value := row[f.ordinal]
		if !f.list {
			positions++
			if s, ok := value.(string); ok {
				valueBytes += int64(len(s))
			} else if value != nil {
				return nil // Preserve the plain builder's conversions.
			}
			continue
		}
		switch values := value.(type) {
		case nil:
		case []string:
			positions += len(values)
			for _, s := range values {
				valueBytes += int64(len(s))
			}
		case []interface{}:
			positions += len(values)
			for _, value := range values {
				if s, ok := value.(string); ok {
					valueBytes += int64(len(s))
				} else if value != nil {
					return nil
				}
			}
		default:
			return nil
		}
	}
	if positions < minDictionaryPositions || valueBytes < minRepeatedStringBytes {
		return nil
	}
	plainBytes := valueBytes + 4*(int64(positions)+1)
	trial := &bindingDictionaryTrial{
		maxUniqueBytes: valueBytes - minRepeatedStringBytes,
		maxValuesBytes: plainBytes - (plainBytes+3)/4 - int64(positions)*dictionaryIndexBytes,
		ids:            make(map[string]int16),
		indices:        array.NewInt16Builder(mem),
	}
	trial.indices.Reserve(positions)
	if f.list {
		trial.offsets = make([]int32, len(rows)+1)
		trial.validity = make([]byte, (len(rows)+7)/8)
	}
	return trial
}

type bindingDictionaryTrial struct {
	maxUniqueBytes, maxValuesBytes int64
	uniqueBytes                    int64
	ids                            map[string]int16
	distinct                       []string
	indices                        *array.Int16Builder
	offsets                        []int32
	validity                       []byte
	nullLists                      int
}

func (t *bindingDictionaryTrial) appendString(value string) bool {
	id, found := t.ids[value]
	if !found {
		n := len(t.distinct)
		uniqueBytes := t.uniqueBytes + int64(len(value))
		// The dictionary can only grow. List offsets and the validity
		// bitmap are unchanged, so they do not enter the estimate.
		if n == maxDictionaryEntries || uniqueBytes > t.maxUniqueBytes ||
			uniqueBytes+4*(int64(n)+2) > t.maxValuesBytes {
			return false
		}
		id = int16(n)
		t.ids[value] = id
		t.distinct = append(t.distinct, value)
		t.uniqueBytes = uniqueBytes
	}
	t.indices.Append(id)
	return true
}

func (t *bindingDictionaryTrial) appendRow(row int, value interface{}) bool {
	if t.offsets == nil {
		if value == nil {
			t.indices.AppendNull()
			return true
		}
		return t.appendString(value.(string))
	}

	t.offsets[row] = int32(t.indices.Len())
	if value == nil {
		t.nullLists++
		return true
	}
	bitutil.SetBit(t.validity, row)
	switch values := value.(type) {
	case []string:
		for _, s := range values {
			if !t.appendString(s) {
				return false
			}
		}
	case []interface{}:
		for _, value := range values {
			if value == nil {
				t.indices.AppendNull()
			} else if !t.appendString(value.(string)) {
				return false
			}
		}
	}
	return true
}

func (t *bindingDictionaryTrial) finish(typ arrow.DataType, rows int, mem memory.Allocator) arrow.Array {
	values := array.NewStringBuilder(mem)
	values.ReserveData(int(t.uniqueBytes))
	values.AppendValues(t.distinct, nil)
	dict := values.NewArray()
	values.Release()
	defer dict.Release()
	indices := t.indices.NewArray()
	defer indices.Release()

	if t.offsets == nil {
		return array.NewDictionaryArray(typ, indices, dict)
	}
	dictionary := array.NewDictionaryArray(typ.(*arrow.ListType).Elem(), indices, dict)
	defer dictionary.Release()
	t.offsets[rows] = int32(indices.Len())
	var validity *memory.Buffer
	if t.nullLists != 0 {
		validity = memory.NewBufferBytes(t.validity)
	}
	offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(t.offsets))
	data := array.NewData(typ, rows, []*memory.Buffer{validity, offsets},
		[]arrow.ArrayData{dictionary.Data()}, t.nullLists, 0)
	defer data.Release()
	return array.NewListData(data)
}

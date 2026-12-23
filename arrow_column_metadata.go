package goclickzetta

import (
	"context"
	"encoding/base64"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/apache/arrow/go/v12/arrow"
	"github.com/apache/arrow/go/v12/arrow/ipc"
)

const (
	arrowMetadataTTL        = 5 * time.Minute
	arrowMetadataFailureTTL = 30 * time.Second
	arrowMetadataTimeout    = 3 * time.Second
	arrowMetadataCacheLimit = 256
)

// The connector scopes the cache to the pool's credentials and endpoint.
// Include the effective route and fully qualified target within that pool.
type arrowMetadataKey struct {
	workspace, virtualCluster string
	path                      [3]string
}

type arrowMetadataEntry struct {
	ready   chan struct{} // non-nil while the lookup is in flight
	expires time.Time
	marked  map[string]struct{}
}

type arrowColumnMetadataCache struct {
	mu      sync.Mutex
	entries map[arrowMetadataKey]*arrowMetadataEntry
}

func (c *arrowColumnMetadataCache) get(ctx context.Context, key arrowMetadataKey,
	load func(context.Context, arrowMetadataKey) (map[string]struct{}, bool)) map[string]struct{} {
	if ctx.Err() != nil {
		return nil
	}
	c.mu.Lock()
	now := time.Now()
	if entry := c.entries[key]; entry != nil {
		if ready := entry.ready; ready != nil {
			c.mu.Unlock()
			select {
			case <-ready:
				return entry.marked
			case <-ctx.Done():
				return nil
			}
		}
		if now.Before(entry.expires) {
			c.mu.Unlock()
			return entry.marked
		}
		delete(c.entries, key)
	}
	if len(c.entries) >= arrowMetadataCacheLimit {
		var oldestKey arrowMetadataKey
		var oldest *arrowMetadataEntry
		for k, entry := range c.entries {
			if entry.ready == nil && (oldest == nil || entry.expires.Before(oldest.expires)) {
				oldestKey, oldest = k, entry
			}
		}
		if oldest == nil {
			c.mu.Unlock()
			return nil
		}
		delete(c.entries, oldestKey)
	}
	if c.entries == nil {
		c.entries = make(map[arrowMetadataKey]*arrowMetadataEntry)
	}
	entry := &arrowMetadataEntry{ready: make(chan struct{})}
	c.entries[key] = entry
	c.mu.Unlock()

	lookupCtx, cancel := context.WithTimeout(ctx, arrowMetadataTimeout)
	defer cancel()
	marked, ok := load(lookupCtx, key)
	ttl := arrowMetadataTTL
	if !ok || lookupCtx.Err() != nil {
		marked, ttl = nil, arrowMetadataFailureTTL
	}

	c.mu.Lock()
	entry.marked, entry.expires = marked, time.Now().Add(ttl)
	if ctx.Err() != nil {
		// A canceled caller must not prevent a later insert from loading metadata.
		delete(c.entries, key)
	}
	close(entry.ready)
	entry.ready = nil
	c.mu.Unlock()
	return marked
}

// Recognize the INSERT shape emitted by GORM, and the equivalent raw SQL.
// Keep unsupported or ambiguous shapes on plain IPC (e.g. missing column list).
const arrowInsertIdentifier = "[A-Za-z_][A-Za-z0-9_$]*|`[^`\\\\\\x00-\\x1f\\x7f]+`"
const arrowInsertPart = "(?:" + arrowInsertIdentifier + ")"

var (
	arrowInsertNameRE = regexp.MustCompile(arrowInsertIdentifier)
	arrowInsertRE     = regexp.MustCompile(`(?i)^\s*insert\s+into\s+(?:table\s+)?(` + arrowInsertPart +
		`(?:\s*\.\s*` + arrowInsertPart + `){0,2})\s*\(\s*(` + arrowInsertPart +
		`(?:\s*,\s*` + arrowInsertPart + `)*)\s*\)\s*(?:using|format)\s+arrow\s*;\s*$`)
)

func arrowIdentifierOK(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsAny(name, "`\\") &&
		strings.IndexFunc(name, unicode.IsControl) < 0
}

// ClickZetta resolves table and column identifiers case-insensitively in ASCII.
func foldArrowIdentifier(name string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, name)
}

func arrowInsertTarget(query string, key arrowMetadataKey, columnCount int) (arrowMetadataKey, []string) {
	match := arrowInsertRE.FindStringSubmatch(query)
	if match == nil {
		return key, nil
	}
	tableParts := arrowInsertNameRE.FindAllString(match[1], -1)
	columns := arrowInsertNameRE.FindAllString(match[2], -1)
	if len(columns) != columnCount {
		return key, nil
	}
	for i, part := range tableParts {
		key.path[len(key.path)-len(tableParts)+i] = strings.Trim(part, "`")
	}
	for i, part := range key.path {
		if !arrowIdentifierOK(part) {
			return key, nil
		}
		key.path[i] = foldArrowIdentifier(part)
	}
	return key, columns
}

type arrowDictionaryHints struct {
	ordinals    []int
	columnNames []string // INSERT column order, indexed by ordinal
}

func (conn *ClickzettaConn) arrowDictionaryColumns(ctx context.Context, query string, key arrowMetadataKey, schema *arrow.Schema) arrowDictionaryHints {
	if conn.arrowMetadata == nil || !hasArrowBindingDictionaryCandidate(schema) {
		return arrowDictionaryHints{}
	}
	key, columns := arrowInsertTarget(query, key, len(schema.Fields()))
	if columns == nil {
		return arrowDictionaryHints{}
	}
	marked := conn.arrowMetadata.get(ctx, key, conn.loadArrowColumnMetadata)
	if len(marked) == 0 {
		return arrowDictionaryHints{}
	}
	var ordinals []int
	for i, name := range columns {
		columns[i] = strings.Trim(name, "`")
		if _, ok := marked[foldArrowIdentifier(columns[i])]; ok {
			ordinals = append(ordinals, i)
		}
	}
	return arrowDictionaryHints{ordinals: ordinals, columnNames: columns}
}

func (h arrowDictionaryHints) annotateSQL(query string, numChunks int, dictionaryChunks []int) string {
	if len(h.ordinals) == 0 {
		return query
	}

	numDictColumns := 0
	for _, count := range dictionaryChunks {
		if count != 0 {
			numDictColumns++
		}
	}
	// execInternal adds a newline before the terminator. Keep the terminator
	// on its own line after the comment.
	terminated := strings.HasSuffix(query, "\n;")
	query = strings.TrimSuffix(query, "\n;")
	var sql strings.Builder
	sql.WriteString(query)
	fmt.Fprintf(&sql, "\n-- Arrow IPC: dictionary_columns=%d; chunks=%d; maybe_low_cardinality_plain=[", numDictColumns, numChunks)
	separator := ""
	for i, ordinal := range h.ordinals {
		if plain := numChunks - dictionaryChunks[i]; plain > 0 {
			// Quote the name so control characters cannot end the line comment.
			fmt.Fprintf(&sql, "%s%s:%d/%d", separator, strconv.Quote(h.columnNames[ordinal]), plain, numChunks)
			separator = ", "
		}
	}
	sql.WriteString("]\n")
	if terminated {
		sql.WriteByte(';')
	}
	return sql.String()
}

func (conn *ClickzettaConn) loadArrowColumnMetadata(ctx context.Context, key arrowMetadataKey) (map[string]struct{}, bool) {
	// Every part was validated by arrowInsertTarget. Without bindings the
	// lookup cannot enter the Arrow INSERT path.
	query := "DESC EXTENDED `" + strings.Join(key.path[:], "`.`") + "`"
	data, err := conn.execInternal(ctx, query, nil)
	if err != nil || data == nil || !data.Success {
		return nil, false
	}
	result := &data.Data.HTTPResponseMessage.HttpResponseMessageResultSet
	chunks, columns := result.MemoryData.Data, result.MetaData.Fields
	if len(chunks) == 0 || len(columns) != 3 {
		// Do not fetch from object storage on the write path.
		return nil, false
	}
	if (columns[0].Name != "column_name" && columns[0].Name != "col_name") ||
		columns[1].Name != "data_type" || columns[2].Name != "comment" {
		return nil, false
	}
	var properties arrowColumnProperties
	for _, chunk := range chunks {
		if !properties.readChunk(chunk) {
			return nil, false
		}
	}
	return properties.marked, true
}

type arrowColumnProperties struct {
	marked       map[string]struct{}
	inProperties bool
	done         bool
}

func (p *arrowColumnProperties) readChunk(chunk string) bool {
	reader, err := ipc.NewReader(base64.NewDecoder(base64.StdEncoding, strings.NewReader(chunk)))
	if err != nil {
		return false
	}
	defer reader.Release()
	for reader.Next() {
		record := reader.Record()
		if record.NumCols() != 3 {
			return false
		}
		for _, col := range record.Columns() {
			typ := col.DataType()
			if dict, ok := typ.(*arrow.DictionaryType); ok {
				typ = dict.ValueType
			}
			if typ.ID() != arrow.STRING {
				return false
			}
		}
		name, value, comment := record.Column(0), record.Column(1), record.Column(2)
		for i, n := 0, int(record.NumRows()); i < n; i++ {
			if name.IsNull(i) || value.IsNull(i) ||
				!p.addRow(name.ValueStr(i), value.ValueStr(i), comment.IsNull(i) || comment.ValueStr(i) == "") {
				return false
			}
		}
	}
	return reader.Err() == nil
}

func (p *arrowColumnProperties) addRow(name, value string, commentEmpty bool) bool {
	if p.done {
		return true
	}
	if !p.inProperties {
		p.inProperties = name == "\n# Column properties" && value == "" && commentEmpty
		return true
	}
	value = strings.TrimSpace(value)
	if !strings.HasPrefix(value, "properties(") {
		p.done = true
		return true
	}
	enabled, valid := parseArrowColumnProperties(value)
	if !valid || name == "" || !commentEmpty {
		return false
	}
	if enabled {
		if p.marked == nil {
			p.marked = make(map[string]struct{})
		}
		// Arrow strings can alias the record's buffers.
		p.marked[strings.Clone(foldArrowIdentifier(name))] = struct{}{}
	}
	return true
}

// DESC EXTENDED emits properties((("key","value"),...)). Values may be SQL
// literals using either quote character and backslash escapes, so match whole
// pairs rather than searching arbitrary property values for the marker.
const descPropertyLiteral = `(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')`

var descPropertyPairRE = regexp.MustCompile(`^\((` + descPropertyLiteral + `),(` + descPropertyLiteral + `)\)`)

func parseArrowColumnProperties(value string) (enabled, valid bool) {
	pairs := strings.TrimPrefix(value, "properties((")
	if pairs == value || !strings.HasSuffix(pairs, "))") {
		return false, false
	}
	pairs = strings.TrimSuffix(pairs, "))")
	for {
		match := descPropertyPairRE.FindStringSubmatch(pairs)
		if match == nil {
			return false, false
		}
		if match[1][1:len(match[1])-1] == "maybe_low_cardinality" {
			enabled = strings.EqualFold(match[2][1:len(match[2])-1], "true")
		}
		pairs = pairs[len(match[0]):]
		if pairs == "" {
			return enabled, true
		}
		if !strings.HasPrefix(pairs, ",") {
			return false, false
		}
		pairs = pairs[1:]
	}
}

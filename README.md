# Go Clickzetta Driver

This topic provides instructions for installing, running, and modifying the Go Clickzetta Driver. The driver supports Go's [database/sql](https://golang.org/pkg/database/sql/) package.

# Prerequisites

The following software packages are required to use the Go Clickzetta Driver.

## Go

The latest driver requires the [Go language](https://golang.org/) 1.25 or higher. The supported operating systems are Linux, Mac OS, and Windows, but you may run the driver on other platforms if the Go language works correctly on those platforms.



# Installation

Get goclickzetta source code, if not installed.

```sh
go get -u github.com/clickzetta/goclickzetta
```

# Versions and Variants

Only the `main` branch is under active development. It decodes results with
Apache Arrow (`github.com/apache/arrow-go/v18`) and is released as plain
`vX.Y.Z` tags, which is what `go get -u` and `@latest` resolve to.

Two older variants exist for applications that cannot take that dependency
set. Both are **frozen**: they receive fixes for security issues and severe
bugs (wrong results, failures to connect or run queries) only, and no new
features.

| Branch | Results | Arrow dependency | Go | Tags | For applications that |
|---|---|---|---|---|---|
| `main` | Arrow | `arrow-go/v18` | 1.25+ | `vX.Y.Z` | can use a current Arrow |
| `arrow_12` (frozen) | Arrow | `arrow/go/v12` | 1.19+ | `vX.Y.Z-arrow12` | must stay on Arrow v12 |
| `text-result-only` (frozen) | CSV | none | 1.19+ | `vX.Y.Z-csv` | cannot depend on Arrow at all, e.g. because an old `github.com/apache/thrift` (v0.13 or earlier) conflicts with the newer thrift that Arrow requires |

Go treats a tag with a suffix as a pre-release, so `go get -u` never selects a
variant. Install a variant by its exact tag, for example:

```sh
go get github.com/clickzetta/goclickzetta@v0.0.19-arrow12
```

and keep that version pinned in `go.mod`. If another dependency in the build
requires a higher `goclickzetta` version, Go replaces the variant with a `main`
release, so check `go list -m github.com/clickzetta/goclickzetta` after
upgrading other modules.

New applications should use `main`.
<!-- 
# Docs

For detailed documentation and basic usage examples, please see the documentation at
[goclickzetta-doc](xxxx).
-->

# Development

The developer notes are hosted with the source code on [GitHub](https://github.com/clickzetta/goclickzetta).

## Running the tests

```bash
make test              # unit tests only, no instance needed
make test-integration  # everything, needs CZ_TEST_DSN
make cov               # unit tests with a coverage profile
```

The tests that talk to a live instance read the DSN from the `CZ_TEST_DSN`
environment variable and skip themselves when it is unset, which is what `make
test` relies on. Point it at a workspace you are willing to have tables created
and dropped in:

```bash
export CZ_TEST_DSN='user:password@https(api.clickzetta.com)/public?virtualCluster=default&workspace=your_workspace&instance=your_instance'
```

The fixture tables carry fixed names, so two integration runs against the same
workspace will drop each other's tables. CI serialises them for that reason.

## Example code

* The following example code demonstrates how to use the Go Clickzetta Driver to connect to a Clickzetta account and run a simple query.

```go

import (
"database/sql"
"fmt"
_ "github.com/clickzetta/goclickzetta"
)

type CountResult struct {
    Count int64
}

db, err := sql.Open("clickzetta", "${username}:${pwd}@${protocol}(${service})/${schema}?virtualCluster=${vc}&workspace=${workspace}&instance=${instanceName}")
if err != nil {
    t.Error(err)
}

res, err := db.Query("select count(1) from table;")
if err != nil {
    t.Error(err)
}

for res.Next() {
    var result CountResult
    err := res.Scan(&result.Count)
    if err != nil {
        t.Error(err)
    }
    fmt.Printf("result is: %v", result)
}



```
* The following example code demonstrates how to use the Go Clickzetta connection to write batch data to a Clickzetta table.

```go
dsn := "${username}:${pwd}@${protocol}(${service})/${schema}?virtualCluster=${vc}&workspace=${workspace}&instance=${instanceName}"
conn, err := connect(dsn)
if err != nil {
t.Error(err)
}
options := BulkloadOptions{
Table:     "table",
Operation: APPEND,
}
stream, err := conn.CreateBulkloadStream(options)
writer, err := stream.OpenWriter(0)
row := writer.CreateRow()
row.SetBigint("id", int64(1))

row.SetString("month", "January")

row.SetBigint("amount", int64(2))

row.SetDecimal("cost", decimal.NewFromFloat(1.1))

writer.WriteRow(row)

writer.Close()
stream.Close()
```

More examples can be found in the [examples](https://github.com/clickzetta/goclickzetta/blob/main/statement_test.go).

## DSN (Data Source Name)
The Data Source Name has a common format, like the following:

```
${username}:${pwd}@${protocol}(${service})/${schema}?virtualCluster=${vc}&workspace=${workspace}&instance=${instanceName}
```
* **username**: The username of the Clickzetta account.
* **pwd**: The password of the Clickzetta account.
* **protocol**: `https` or `http`. Since v0.0.20 it may be omitted, as in `${username}:${pwd}@(${service})/...`, and then defaults to `https`. Releases up to and including v0.0.19 fail with `unsupported protocol scheme ""` when it is omitted, so write it out when you depend on those versions.
* **service**: The Clickzetta service name.
* **schema**: The Clickzetta schema name.
* **vc**: The Clickzetta virtual cluster name.
* **workspace**: The Clickzetta workspace name.
* **instanceName**: The Clickzetta instance name.

### Optional Parameters

Additional parameters can be appended to the DSN as query string key-value pairs and are stored in `Config.Params`. Currently supported optional parameters:

* **separate_params**: When set to `true`, INSERT statements will send parameter bindings as Arrow IPC binary data instead of interpolating them into the SQL string. This is recommended for bulk INSERT operations as it avoids SQL injection risks and improves performance. Default value is `false`.
* **arrow_batch_size**: Maximum rows per Arrow record batch for batch INSERTs that use `separate_params`. Each batch is sent as its own IPC stream in `binaryValues.inputs` within the same SQL job. Accepts a positive integer. Defaults to `10000`.
* **gzip_request** enables gzip compression of the JSON request body for SQL job submissions (`/lh/submitJob`). Defaults to `false`. Enable it with `&gzip_request=true` in the DSN or set `gzip_request` to `true` in `Config.Params`.

Example DSN with `separate_params`:
```
${username}:${pwd}@${protocol}(${service})/${schema}?virtualCluster=${vc}&workspace=${workspace}&instance=${instanceName}&separate_params=true&arrow_batch_size=5000
```

* **cz.sql.string.literal.escape.mode**: How the driver escapes string literals it interpolates into a statement. The resolved mode is also sent to the server as a query hint of the same name, so both sides agree on how to read the literal. Accepted values:
  * `backslash` (default), or the aliases `0` and `1`: escape `'` as `\'` and `\` as `\\`.
  * `quote_backslash`, or the alias `3`: escape `'` as `\'` and `\` as `\\`. This mode accepts `''` as well, but the backslash form is used because a doubled quote is ambiguous in it, so the encoding is identical to `backslash`.
  * `quote`, or the alias `2`: double `'` as `''` and treat `\` as an ordinary character.

  Values are parsed the same way as in the Java driver: surrounding whitespace is trimmed, case is ignored, and an empty value means the option is not configured and selects the default. An unsupported value is rejected before submission rather than replaced with the default. The hint sent to the server always carries the canonical name, not the alias or the original spelling.

  **Only select `quote` against a server known to honour this hint.** It is the one mode whose safety depends on the server: a server that ignores the hint drops a doubled single quote and still treats `\` as an escape, so `O'Brien` silently arrives as `OBrien`, and a value ending in a backslash swallows the closing quote and lets the remainder of the value be parsed as SQL. The `backslash` default does not depend on the hint taking effect. If you are unsure whether your server honours it, check with `select 'O''Brien'` — a server that honours `quote` returns `O'Brien`, one that ignores it returns `OBrien`.

  If this option is supplied through `WithDriverFlags`, it takes precedence over the DSN value. The mode can be overridden per statement that way. The driver and the server **must** agree on this mode: if the server ignores the hint and parses literals under a different convention, an escaped quote can terminate the literal early.

The mode also decides where a string literal ends while the driver scans the statement, which is why it is resolved before the statement is split.

The `r`/`R` prefix is recognised while scanning. A raw string processes no escapes, so `r'C:\'` is a complete literal holding one backslash and `length(r'a\\b')` is 4 — the mode does not apply inside one. This matters for statements such as `COPY INTO ... ('escape'=r'\')`, whose literal ends with a backslash. A quote directly behind a name that happens to end in `r` is not treated as a prefix.

* **query_tag**: A tag attached to every job submitted on the connection, sent to the server as `jobDesc.queryTag` (the same field the Java driver uses), so jobs can be found by tag in job history. It is at most 1000 characters long; a longer tag is rejected before the job is submitted. The tag can also be set per statement:
  * with a prefix setting in front of the statement, such as `set query_tag='nightly_etl'; select 1` or `query_tag=nightly_etl; select 1`. The name is matched case-insensitively and one pair of matching single or double quotes around the value is removed. The prefix is consumed by the driver and is not sent as a hint;
  * through `WithDriverFlags(ctx, goclickzetta.DriverFlags{"query_tag": "nightly_etl"})`.

  When several are present, `WithDriverFlags` wins over the statement prefix, which wins over the DSN. An empty value counts as not set and leaves the lower-priority source in place. A `SET query_tag=...` statement executed on its own is sent to the server as ordinary SQL; the driver does not remember it on the connection, because `database/sql` may run the next statement on a different connection.

### Arrow dictionary encoding

For Arrow INSERTs with an explicit target column list (including GORM batch creates), mark the columns to consider:

```sql
ALTER TABLE my_table CHANGE COLUMN my_column SET PROPERTIES ('maybe_low_cardinality'='true');
```

The driver looks up column properties only if the inferred Arrow schema contains a string or string-list column. It caches properties by fully qualified table and connection pool for five minutes, including tables without any marked columns. Concurrent cache misses for the same table share one `DESC EXTENDED` lookup. If the lookup fails, inserts use plain IPC and retry the lookup after 30 seconds. SQL forms where the driver cannot determine the target or column order also use plain IPC.

Marked string or string-list columns start with dictionary encoding and fixed 16-bit indices. The driver checks the uncompressed byte cost as the dictionary grows. If a column stops fitting, the driver rebuilds only that column as plain and adjusts the schema before serializing. A batch with no fallbacks reuses the planned schema. Each IPC stream is ZSTD-compressed once, so the estimate does not guarantee fewer wire bytes.

If the driver finds columns marked `maybe_low_cardinality` in the Arrow INSERT, the submitted SQL includes a comment reporting the dictionary results before the final semicolon:

```sql
INSERT INTO my_table (status) USING ARROW
-- Arrow IPC: dictionary_columns=1; chunks=2; maybe_low_cardinality_plain=["status":1/2]
;
```

Here one column used a dictionary in at least one chunk, and the marked `status` column used plain encoding in one of the two chunks. Unmarked columns are not listed. If the insert has no marked columns, the comment is omitted.

Set the property to `false` to disable it for a column; existing cache entries can take up to five minutes to expire. Only mark columns when the server accepts Arrow IPC dictionary types. The old `arrow_dictionary` DSN parameter has no effect.

### String Bindings

A `string` binding must be valid UTF-8. Invalid bytes are rejected with an error rather than being sent, because the request is JSON-encoded on the way out and `encoding/json` would silently replace them with U+FFFD. Pass such data as `[]byte` instead.

The statement itself is checked the same way, so a query carrying invalid UTF-8 is rejected instead of reaching the server altered.

### Numeric Bindings

Integers and finite floats are interpolated as bare literals. A placeholder that sits directly behind a `-` gets a space in front of it, because otherwise a negative value's sign would merge with that operator: `SELECT 1-?` bound to `-5` would become `SELECT 1--5`, where `--` opens a line comment and truncates the statement. It becomes `SELECT 1- -5` instead. A space is used rather than parentheses because whitespace cannot change what a statement means, while grouping can: `INTERVAL (-5) DAY` yields a `timestamp_ltz` where `INTERVAL -5 DAY` yields a `date`. `NaN` and the infinities are rejected, since neither has a literal form.

### Binary Bindings

A `[]byte` binding is rendered as the hexadecimal `BINARY` literal `X'...'`, so an empty slice becomes `X''`.

### Nullable and Pointer Bindings

Types that only implement `driver.Valuer` — `sql.NullString`, `sql.NullInt64` and friends — plus pointers to supported types are unwrapped before interpolation, so a null value becomes `NULL`.

### Time Bindings

A `time.Time` binding is rendered as `timestamp 'YYYY-MM-DD HH:MM:SS[.ffffff]±HH:MM'`. The fraction is capped at six digits because microseconds are the maximum `TIMESTAMP` precision the server supports, and trailing zeros are dropped, so a whole-second value renders without a decimal point.

The zone offset is part of the literal. `TIMESTAMP` is `TIMESTAMP_LTZ` by default, so the server resolves the instant from that offset; a `TIMESTAMP_NTZ` column ignores it and keeps the wall-clock time as written. Convert with `In()` first if the wall-clock rendering matters:

```go
db.Exec("INSERT INTO t VALUES (?)", ts.In(time.UTC))
```

### Complex-Type Bindings

Values for `ARRAY`, `MAP` and `STRUCT` columns are passed with `RawSQLValue`, which is interpolated verbatim:

```go
db.Exec("INSERT INTO t VALUES (?)", goclickzetta.RawSQLValue("array(1,2,3)"))
```

The caller owns the safety of that fragment; never build a `RawSQLValue` from untrusted input, because its contents reach the server as executable SQL.

> **Breaking change**: earlier versions detected complex types by sniffing the binding string for an `array(`/`map(`/`struct(` prefix and passing it through unquoted, which let any user-supplied string reach the server as SQL. Plain strings are now always emitted as quoted literals. Bindings that relied on the old prefix behaviour must be wrapped in `RawSQLValue`.
>
> Two related behaviour changes come with the safe interpolation: a `?` inside a string literal, quoted identifier or comment is no longer treated as a placeholder (`... LIKE '%?%'` now reports `too many bindings for placeholders` instead of silently substituting), and interpolation failures are returned as errors instead of being ignored.
>
> A `time.Time` binding now carries its zone offset into the literal, where earlier versions emitted a bare wall clock. This one changes data rather than raising an error: writing a value whose zone differs from the server session zone into a `TIMESTAMP` (`TIMESTAMP_LTZ`) column now stores the instant the value denotes, not the same wall clock reinterpreted in the server's zone. Call `In()` if the previous rendering is what you want — see [Time Bindings](#time-bindings).

When User use the Clickzetta driver to execute SQL and write batch data , must construct the DSN.

## PUT and GET

`PUT` uploads local files to a volume and `GET` downloads volume files to the local machine. Run them with `db.Query`, `db.Exec` or a prepared statement; the driver asks the server for presigned URLs and transfers the files itself, as the Java driver does.

```go
// Upload one file to the user volume, under the directory d.
rows, err := db.Query("PUT '/tmp/a.csv' TO USER VOLUME SUBDIRECTORY 'd'")
if err != nil {
	log.Fatal(err)
}
defer rows.Close()
for rows.Next() {
	var source, target, status string
	var sourceSize, targetSize int64
	if err := rows.Scan(&source, &target, &sourceSize, &targetSize, &status); err != nil {
		log.Fatal(err)
	}
	fmt.Println(source, "->", target, status)
}

// Download it into /tmp/out/ (the directory is created if it is missing).
if _, err := db.Exec("GET USER VOLUME FILE 'd/a.csv' TO '/tmp/out/'"); err != nil {
	log.Fatal(err)
}
```

A statement is treated as PUT or GET when its last statement, after leading comments, starts with `PUT` or `GET` (any case). Prefix settings such as `set query_tag='x'; PUT ...` are kept for every job the transfer submits.

* **PUT**: a local path ending in `/` or `*` names a directory. The driver uploads every file under it, recursively; symbolic links to directories are not followed, links to files are uploaded. The `SOURCE_PREFIX` option is a prefix of the local path, such as `SOURCE_PREFIX = '/data/2024/'`: only files whose path starts with it are uploaded, and the server strips it from the path, so the directories below it are kept under the target subdirectory. Up to 8 files are uploaded at a time.
* **GET**: if the local path is an existing directory or ends with a path separator, the file is written to that directory under its volume file name; otherwise it is written to the path itself.

`Query` returns one row per file with these columns:

| Column | PUT | GET |
| --- | --- | --- |
| `source` | local file path | volume file name |
| `target` | volume file path | absolute local file path |
| `source_size`, `target_size` (int64) | size of the local file | size of the downloaded file |
| `status` | `SUCCEED` | `SUCCEED` |

`Exec` performs the same transfer and returns a result whose query ID is the job ID of the PUT or GET. If the server reports the job as failed, or any file fails to transfer, both return an error; the error lists every failed file and the job ID, and never contains the signature of a presigned URL. BulkLoad's internal PUTs are not affected.

## BulkLoad
Users can use BulkLoad to write data to Clickzetta.BulkLoad has three modes: APPEND, OVERWRITE, and UPSERT. The default mode is APPEND.
* **APPEND**: The APPEND mode appends data to the table. 
* **OVERWRITE**: The OVERWRITE mode overwrites the table. If the table has data, the data is deleted. 
* **UPSERT**: The UPSERT mode updates the table. Users must specify the primary key when using this mode. If the primary key exists, the data is updated. If the primary key does not exist, the data is inserted.



## Row
Users can use Row to write data to Clickzetta. Row has the following methods:
* **SetBigint**: Sets the value of a int64 column.
* **SetBoolean**: Sets the value of a boolean column.
* **SetDate**: Sets the value of a date column. (value should be string. eg: "2023-01-01")
* **SetDecimal**: Sets the value of a decimal.Decimal column.
* **SetDouble**: Sets the value of a float64 column.
* **SetFloat**: Sets the value of a float32 column.
* **SetInt**: Sets the value of an int32 column.
* **SetSmallint**: Sets the value of a int16 column.
* **SetString**: Sets the value of a string column.
* **SetTimestamp**: Sets the value of a timestamp column. (value should be string. eg: "2023-01-01 00:00:00")
* **SetTinyInt**: Sets the value of an int8 column.

## Support

For official support, contact Clickzetta support at:
[https://www.yunqi.tech](https://www.yunqi.tech).


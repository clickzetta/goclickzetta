package goclickzetta

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/clickzetta/goclickzetta/protos/bulkload/ingestion"
	"github.com/clickzetta/goclickzetta/protos/bulkload/util"
	"github.com/golang/protobuf/jsonpb"
	"github.com/golang/protobuf/proto"
	rlog "github.com/sirupsen/logrus"
	"github.com/valyala/fastjson"
)

type requestPath string

const (
	SubmitJobRequestPath requestPath = "/lh/submitJob"
	GetJobResultPath     requestPath = "/lh/getJob"
	CancelJobPath        requestPath = "/lh/cancelJob"
	GetTokenPath         requestPath = "/clickzetta-portal/user/loginSingle"
	GETWAYPATH           requestPath = "/igs/gatewayEndpoint"
)

// cancelJob 请求中 user_agent 的默认取值，用于区分任务被取消的来源
const (
	// cancelUserAgentByTimeout 表示 SDK 因作业超时自动发起的取消
	cancelUserAgentByTimeout = "gosdk_by_timeout"
	// cancelUserAgentByUser 表示外部主动调用取消但未指定 user agent
	cancelUserAgentByUser = "gosdk_by_user"
)

// HTTPTransport is the default transport configuration.
// Deprecated: kept for backward compatibility. Each connection now creates its own transport.
var HTTPTransport = newHTTPTransport()

// newHTTPTransport creates a new http.Transport for each connection,
// so that closing one connection's transport won't affect others.
func newHTTPTransport() *http.Transport {
	return &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second, // 连接超时时间
			KeepAlive: 60 * time.Second, // 保持长连接的时间
		}).DialContext, // 设置连接的参数
		MaxIdleConns:          500,              // 最大空闲连接
		IdleConnTimeout:       60 * time.Second, // 空闲连接的超时时间
		ExpectContinueTimeout: 30 * time.Second, // 等待服务第一个响应的超时时间
		MaxIdleConnsPerHost:   100,              // 每个host保持的空闲连接数
	}
}

type atomicBool = atomic.Bool

type driverTimeoutError struct {
	msg string
}

func (e driverTimeoutError) Error() string   { return e.msg }
func (e driverTimeoutError) Timeout() bool   { return true }
func (e driverTimeoutError) Temporary() bool { return true }

type ClickzettaConn struct {
	ctx           context.Context
	cfg           *Config
	internal      InternalClient
	arrowMetadata *arrowColumnMetadataCache

	// jobMu 保护 currentJobId 和 jobCancelled，Cancel 通常来自其它 goroutine
	jobMu        sync.Mutex
	currentJobId *jobId
	jobCancelled bool

	// tokenMu guards cfg.Token and tokenAt. A login token is renewed once
	// tokenRefresh has passed since the last login attempt, as JDBC does;
	// tokenRefresh is 0 for a caller-provided magic_token, which is never
	// renewed.
	tokenMu      sync.Mutex
	tokenAt      time.Time
	tokenRefresh time.Duration
}

// defaultTokenRefresh matches JDBC's default token_expire_time_ms.
const defaultTokenRefresh = time.Hour

const traceTimingFlag = "trace_timing"

const (
	// queryTagParam names the query tag in the DSN, in a statement prefix
	// and in WithDriverFlags. It is sent as jobDesc.queryTag, not as a hint.
	queryTagParam = "query_tag"
	// maxQueryTagLength is the longest query tag accepted, in characters.
	maxQueryTagLength = 1000
)

const (
	maxResponseErrorCodeBytes    = 128
	maxResponseErrorMessageBytes = 1024
)

var traceTimingEnvironmentEnabled = parseConfigBool(os.Getenv("CLICKZETTA_TRACE_TIMING"))

type levelEnabledLogger interface {
	IsLevelEnabled(level rlog.Level) bool
}

type timingTrace struct {
	enabled bool
	entry   *rlog.Entry
}

type queryDiagnostics struct {
	log   *rlog.Entry
	trace timingTrace
}

func parseConfigBool(value string) bool {
	enabled, err := strconv.ParseBool(strings.TrimSpace(value))
	return err == nil && enabled
}

func (conn *ClickzettaConn) traceTimingEnabled(ctx context.Context) bool {
	if traceTimingEnvironmentEnabled {
		return true
	}
	if ctx != nil {
		if value, ok := GetDriverFlag(ctx, traceTimingFlag); ok {
			return parseConfigBool(value)
		}
	}
	if conn != nil && conn.cfg != nil && conn.cfg.Params != nil {
		if value, ok := conn.cfg.Params[traceTimingFlag]; ok && value != nil {
			return parseConfigBool(*value)
		}
	}
	return false
}

func (conn *ClickzettaConn) newTimingTrace(ctx context.Context, entry *rlog.Entry) timingTrace {
	if !conn.traceTimingEnabled(ctx) {
		return timingTrace{}
	}
	// SFLogger does not require IsLevelEnabled, so a custom logger injected via SetLogger
	// may not implement it. Failing the assertion deliberately keeps tracing on: emitting
	// traces the user explicitly asked for beats silently dropping them.
	if levelLogger, ok := logger.(levelEnabledLogger); ok && !levelLogger.IsLevelEnabled(rlog.DebugLevel) {
		return timingTrace{}
	}
	if entry == nil {
		entry = logger.WithContext(ctx)
	}
	return timingTrace{enabled: true, entry: entry}
}

func (conn *ClickzettaConn) newQueryDiagnostics(ctx context.Context) queryDiagnostics {
	entry := logger.WithContext(ctx)
	return queryDiagnostics{
		log:   entry,
		trace: conn.newTimingTrace(ctx, entry),
	}
}

func (trace timingTrace) start() time.Time {
	if !trace.enabled {
		return time.Time{}
	}
	return time.Now()
}

func (trace timingTrace) record(jobID string, phase string, start time.Time, fields ...interface{}) {
	if !trace.enabled || trace.entry == nil {
		return
	}
	message := fmt.Sprintf("[clickzetta timing] job_id=%s phase=%s elapsed_ms=%.3f", jobID, phase, float64(time.Since(start).Microseconds())/1000.0)
	for i := 0; i+1 < len(fields); i += 2 {
		message += fmt.Sprintf(" %v=%v", fields[i], fields[i+1])
	}
	trace.entry.Debugln(message)
}

func (diagnostics queryDiagnostics) errorf(format string, args ...interface{}) {
	if diagnostics.log != nil {
		diagnostics.log.Errorf(format, args...)
		return
	}
	logger.Errorf(format, args...)
}

var (
	queryIDPattern = `[\w\-_]+`
	queryIDRegexp  = regexp.MustCompile(queryIDPattern)
	errMutex       = &sync.Mutex{}
)

func (conn *ClickzettaConn) exec(
	ctx context.Context,
	query string,
	noResult bool,
	isInternal bool,
	describeOnly bool,
	bindings []driver.NamedValue) (
	*execResponse, error) {
	logger.WithContext(ctx).Debugf("exec: query_length=%d", len(query))
	trace := conn.newTimingTrace(ctx, nil)
	if query == "" {
		logger.WithContext(ctx).Errorf("empty SQL query")
		return nil, driver.ErrSkip
	}
	if !strings.HasSuffix(query, ";") {
		query += ";"
	}

	// CZLH-57015: at most 1 re-execute with a new jobId (aligned with Java)
	const maxReExecute = 2
	for attempt := 0; attempt < maxReExecute; attempt++ {
		execStart := trace.start()
		res, err := conn.execInternal(ctx, query, bindings)
		if trace.enabled {
			trace.record(dataJobID(res), "exec_internal", execStart, "attempt", attempt+1)
		}
		if err != nil {
			// check if re-execute is needed (CZLH-57015: regenerate jobId and retry)
			if _, ok := err.(*reExecuteError); ok {
				logger.WithContext(ctx).Infof("re-executing with new jobId, attempt %d/%d", attempt+1, maxReExecute)
				continue
			}
			logger.WithContext(ctx).Errorf("execInternal error: %v", err)
			return res, err
		}
		return res, nil
	}

	return nil, fmt.Errorf("exec failed after %d re-execute attempts", maxReExecute)
}

// error codes for retry logic, aligned with Java CZStatement
const (
	errorCodeNeedReExecute        = "CZLH-57015"
	errorCodeJobNotExist          = "CZLH-60005"
	errorCodeJobAlreadyExist      = "CZLH-60007"
	errorCodeRequestStatusUnknown = "CZLH-60022"
	errorCodeRequestNotSubmitted  = "CZLH-60023"
	defaultMaxRetries             = 10
	defaultArrowBatchSize         = 10000
	// defaultSubmitHoldSeconds is how long the server may hold a HYBRID
	// submit before answering with the job still running.
	defaultSubmitHoldSeconds = 30
)

// getMaxRetries returns the configured max retries or the default value
func (conn *ClickzettaConn) getMaxRetries() int {
	if conn.cfg.Params != nil {
		if v, ok := conn.cfg.Params["sdk.query.max.retries"]; ok && v != nil {
			if n, err := strconv.Atoi(*v); err == nil && n > 0 {
				return n
			}
		}
	}
	return defaultMaxRetries
}

// sleepWithBackoff sleeps for the given interval and returns the next interval (exponential backoff, capped at 3s)
func sleepWithBackoff(ctx context.Context, intervalMs int) int {
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(intervalMs) * time.Millisecond):
	}
	next := intervalMs * 2
	if next > 3000 {
		next = 3000
	}
	return next
}

const (
	initialJobPollInterval = 50 * time.Millisecond
	maxJobPollInterval     = time.Second
)

// waitForNextJobPoll backs off normal polling like JDBC. A pending job timeout
// can shorten this wait so the loop can cancel the job on time.
func waitForNextJobPoll(ctx context.Context, interval time.Duration, timeout int, startTime time.Time) time.Duration {
	delay := interval
	if timeout > 0 {
		remaining := float64(timeout) - time.Since(startTime).Seconds()
		if remaining < delay.Seconds() {
			delay = time.Duration(remaining * float64(time.Second))
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	next := interval * 2
	if next > maxJobPollInterval {
		return maxJobPollInterval
	}
	return next
}

func sanitizeResponseText(value *fastjson.Value, maxBytes int) string {
	if value == nil {
		return ""
	}
	raw := value.GetStringBytes()
	if raw == nil {
		return ""
	}
	text := strings.Map(func(character rune) rune {
		if unicode.IsControl(character) {
			return ' '
		}
		return character
	}, strings.TrimSpace(string(raw)))
	text = strings.Join(strings.Fields(text), " ")
	if len(text) <= maxBytes {
		return text
	}

	const truncationMarker = "..."
	end := maxBytes - len(truncationMarker)
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end] + truncationMarker
}

func getResponseString(jsonValue *fastjson.Value, maxBytes int, keys ...string) string {
	if jsonValue == nil {
		return ""
	}
	for _, key := range keys {
		if !jsonValue.Exists(key) {
			continue
		}
		if text := sanitizeResponseText(jsonValue.Get(key), maxBytes); text != "" {
			return text
		}
	}
	return ""
}

// getResponseErrorCode extracts the error code from a submit job response JSON
func getResponseErrorCode(jsonValue *fastjson.Value) string {
	if jsonValue == nil {
		return ""
	}
	for _, container := range []string{"status", "respStatus"} {
		if jsonValue.Exists(container) {
			if code := getResponseString(jsonValue.Get(container), maxResponseErrorCodeBytes, "errorCode"); code != "" {
				return code
			}
		}
	}
	return ""
}

// getResponseErrorMessage extracts the human readable error message from a job response JSON.
// errorCode classifies the failure, errorMessage explains it: both are needed to make a
// failure actionable, so this mirrors getResponseErrorCode's status/respStatus lookup.
func getResponseErrorMessage(jsonValue *fastjson.Value) string {
	if jsonValue == nil {
		return ""
	}
	for _, container := range []string{"status", "respStatus"} {
		if !jsonValue.Exists(container) {
			continue
		}
		if message := getResponseString(jsonValue.Get(container), maxResponseErrorMessageBytes, "message", "errorMessage"); message != "" {
			return message
		}
	}
	return ""
}

// formatLoginFailure summarises why a login response carried no token, using the
// fields the portal returns rather than the whole body.
func formatLoginFailure(responseJson *fastjson.Value) string {
	if responseJson == nil {
		return "empty login response"
	}
	parts := make([]string, 0, 2)
	if code := getResponseErrorCode(responseJson); code != "" {
		parts = append(parts, "error_code: "+code)
	}
	message := getResponseString(responseJson, maxResponseErrorMessageBytes, "message", "errorMessage", "msg")
	if message == "" {
		message = getResponseErrorMessage(responseJson)
	}
	if message != "" {
		parts = append(parts, "message: "+message)
	}
	if len(parts) == 0 {
		return "response contained no data token"
	}
	return strings.Join(parts, ", ")
}

func formatJobFailure(jobID string, responseJson *fastjson.Value) string {
	message := fmt.Sprintf("job failed, jobid: %s", jobID)
	if errorCode := getResponseErrorCode(responseJson); errorCode != "" {
		message += ", error_code: " + errorCode
	}
	if errorMessage := getResponseErrorMessage(responseJson); errorMessage != "" {
		message += ", error_message: " + errorMessage
	}
	return message
}

// mergeDriverFlagHints copies the driver flags into the statement hints and then
// declares the escaping convention the driver actually used.
//
// The escape mode is written last on purpose: an inline statement hint or a
// driver flag can carry the same key, and the mode the literals were encoded
// with is the only value that keeps the driver and the server in agreement. It
// goes out in its canonical spelling, because configuration may use a numeric
// alias or a different case and only the names are known to be understood.
func mergeDriverFlagHints(hints map[string]interface{}, flags DriverFlags, escapeMode sqlEscapeMode) {
	for k, v := range flags {
		switch k {
		case "workspace", "virtualCluster", "schema", "catalog", queryTagParam, traceTimingFlag:
			// these are handled separately as structured request parameters
			continue
		default:
			hints[k] = v
		}
	}
	hints[stringLiteralEscapeModeHint] = string(escapeMode)
}

// stringEscapeMode resolves the string literal escaping convention: a driver
// flag overrides the DSN, which overrides the default.
func (conn *ClickzettaConn) stringEscapeMode(flags DriverFlags) (sqlEscapeMode, error) {
	rawEscapeMode := defaultStringEscapeMode
	if value, ok := flags[stringLiteralEscapeModeHint]; ok {
		rawEscapeMode = value
	} else if conn.cfg.Params != nil {
		if value, ok := conn.cfg.Params[stringLiteralEscapeModeHint]; ok && value != nil {
			rawEscapeMode = *value
		}
	}
	return resolveStringEscapeMode(rawEscapeMode)
}

func (conn *ClickzettaConn) execInternal(ctx context.Context, query string, bindings []driver.NamedValue) (*execResponse, error) {
	return conn.execStatement(ctx, query, bindings, true)
}

func (conn *ClickzettaConn) execStatement(ctx context.Context, query string, bindings []driver.NamedValue, trackJob bool) (*execResponse, error) {
	flags := GetDriverFlags(ctx)

	// The request is JSON-encoded, and encoding/json replaces invalid UTF-8
	// with U+FFFD without reporting it, so the server would silently run a
	// different statement than the caller wrote.
	if !utf8.ValidString(query) {
		return nil, fmt.Errorf("query is not valid UTF-8")
	}

	workspace := conn.cfg.Workspace
	if value, ok := flags["workspace"]; ok && value != "" {
		workspace = value
	}
	id := jobId{
		ID:         formatJobId(),
		Workspace:  workspace,
		InstanceId: 0,
	}
	if trackJob {
		conn.setCurrentJob(id)
		defer conn.clearCurrentJob()
	}

	logger.WithContext(ctx).Debugf("execInternal: query_length=%d with jobid: %v", len(query), id.ID)
	trace := conn.newTimingTrace(ctx, nil)
	execInternalStart := trace.start()
	if trace.enabled {
		defer trace.record(id.ID, "exec_internal_total", execInternalStart)
	}
	finalResponse := &execResponse{}
	finalResponse.Data.JobId = id.ID
	finalResponse.Data.QuerySQL = query
	hints := make(map[string]interface{})
	hints["cz.sql.adhoc.result.type"] = "embedded"
	hints["cz.sql.adhoc.default.format"] = "arrow"
	hints["cz.sql.job.result.file.presigned.url.enabled"] = "true"
	hints["cz.sql.job.result.file.presigned.url.ttl"] = "3600"
	hints[sdkInfoHint] = sdkInfo()
	// Resolve the escaping convention and declare it to the server for every
	// statement, not only the interpolated ones: the server parses literals the
	// application wrote by hand under the same mode.
	escapeMode, err := conn.stringEscapeMode(flags)
	if err != nil {
		return nil, fmt.Errorf("bind query parameters: %w", err)
	}

	sdkJobTimeout := 0
	// splitSQL has to know the escape mode: it decides where a string literal
	// ends, and a semicolon inside one must not split the statement.
	multiQueries := splitSQL(query, escapeMode)
	if len(multiQueries) == 0 {
		// Nothing but separators: there is no statement to run, and the
		// indexing below would panic on the empty slice.
		return nil, fmt.Errorf("query contains no statement")
	}

	// set query as the last query in multiQueries
	query = multiQueries[len(multiQueries)-1]
	query = query + "\n;"

	// cz.* parameters in the DSN are SQL parameters for the server. The SQL
	// prefix overrides them, and WithDriverFlags overrides both.
	for k, v := range conn.cfg.Params {
		if strings.HasPrefix(k, "cz.") && v != nil {
			hints[k] = *v
		}
	}

	// query_tag goes out as jobDesc.queryTag, not as a hint. WithDriverFlags
	// overrides the statement prefix, which overrides the DSN; an empty value
	// counts as not set and leaves the lower-priority source in place.
	queryTag := ""
	if v, ok := conn.cfg.Params[queryTagParam]; ok && v != nil && *v != "" {
		queryTag = *v
	}

	settings := multiQueries[:len(multiQueries)-1]
	for i, hint := range settings {
		key, value, err := parsePrefixHint(hint)
		if err != nil {
			return nil, fmt.Errorf("statement %d of %d: %w", i+1, len(multiQueries), err)
		}
		if key == "sdk.job.timeout" {
			timeout, err := strconv.Atoi(value)
			if err != nil {
				return nil, fmt.Errorf("invalid sdk.job.timeout hint %q: %w", value, err)
			}
			sdkJobTimeout = timeout
			continue
		}
		if strings.EqualFold(key, queryTagParam) {
			if tag := unquotePrefixValue(value); tag != "" {
				queryTag = tag
			}
			continue
		}
		hints[key] = value
	}
	mergeDriverFlagHints(hints, flags, escapeMode)
	if v, ok := flags[queryTagParam]; ok && v != "" {
		queryTag = v
	}
	if n := utf8.RuneCountInString(queryTag); n > maxQueryTagLength {
		return nil, fmt.Errorf("query_tag is %d characters long, the limit is %d", n, maxQueryTagLength)
	}

	// The server holds a HYBRID submit for up to submitHold seconds. A shorter
	// sdk.job.timeout must shorten the hold, otherwise the job cannot be
	// stopped before the server answers the submit.
	submitHold := defaultSubmitHoldSeconds
	if sdkJobTimeout > 0 && sdkJobTimeout < submitHold {
		submitHold = sdkJobTimeout
	}

	schema := conn.cfg.Schema
	if v, ok := flags["schema"]; ok && v != "" {
		schema = v
	}
	catalog := workspace
	if v, ok := conn.cfg.Params["catalog"]; ok && v != nil {
		catalog = *v
	}
	if v, ok := flags["catalog"]; ok && v != "" {
		catalog = v
	}
	virtualCluster := conn.cfg.VirtualCluster
	if v, ok := flags["virtualCluster"]; ok && v != "" {
		virtualCluster = v
	}

	isSeparate := false
	if conn.cfg.Params != nil {
		if value, ok := conn.cfg.Params["separate_params"]; ok && value != nil {
			isSeparate = parseConfigBool(*value)
		}
	}

	// The Arrow path needs the whole batch in bindings[0], so route to it only
	// when the binding really is a batch. Otherwise a plain single-row INSERT
	// under separate_params would skip interpolation and then fail in
	// convertBindingsToArrowBinary.
	useArrowBindings := shouldUseArrowBindings(query, bindings, isSeparate)

	// use bindings to fill the ? placeholders in query
	if len(bindings) > 0 && !useArrowBindings {
		interpolatedQuery, err := replacePlaceholders(query, bindings, escapeMode)
		if err != nil {
			return nil, fmt.Errorf("bind query parameters: %w", err)
		}
		query = interpolatedQuery
	}

	// convert bindings to Arrow IPC binary data
	arrowBinary := [][]byte{}
	if useArrowBindings {
		batchSize := defaultArrowBatchSize
		if value := conn.cfg.Params["arrow_batch_size"]; value != nil {
			batchSize, err = strconv.Atoi(strings.TrimSpace(*value))
			if err != nil || batchSize <= 0 {
				return nil, fmt.Errorf("invalid arrow_batch_size: want a positive integer")
			}
		}
		rows := bindings[0].Value.([][]interface{})
		bindingSchema, err := inferArrowBindingSchema(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to convert bindings to arrow format: %w", err)
		}
		var dictionaryHints arrowDictionaryHints
		if len(settings) == 0 {
			// Prefix hints can change how a statement is interpreted. Resolve
			// eligibility only when we can describe the same target safely.
			key := arrowMetadataKey{
				workspace:      workspace,
				virtualCluster: virtualCluster,
				path:           [3]string{catalog, schema, ""},
			}
			dictionaryHints = conn.arrowDictionaryColumns(ctx, query, key, bindingSchema)
			if err := ctx.Err(); err != nil {
				return finalResponse, err
			}
		}
		var dictionaryChunks []int
		arrowBinary, dictionaryChunks, err = convertBindingsToArrowBinary(rows, bindingSchema, batchSize, dictionaryHints.ordinals)
		if err != nil {
			logger.WithContext(conn.ctx).Errorf("failed to convert bindings to arrow format: %v", err)
			return nil, fmt.Errorf("failed to convert bindings to arrow format: %w", err)
		}
		query = dictionaryHints.annotateSQL(query, len(arrowBinary), dictionaryChunks)
	}

	sqlConfig := sqlJobConfig{
		TimeOut:        int64(0),
		AdhocSizeLimit: "0",
		AdhocRowLimit:  "0",
		Hint:           hints,
	}

	sqls := append(make([]string, 0), query)
	sqljob := sqlJob{
		Query: sqls,
		DefaultNamespace: []string{
			catalog,
			schema,
		},
		SQLJobConfig: &sqlConfig,
		BinaryValues: &BinaryValues{
			inputs: arrowBinary,
		},
	}

	jd := jobDesc{
		VirtualCluster:       virtualCluster,
		JobType:              SQL_JOB,
		JobId:                &id,
		JobName:              "SQL_JOB",
		UserId:               0,
		JobRequestMode:       HYBRID,
		HybirdPollingTimeout: int64(submitHold),
		JobConfig:            map[string]interface{}{},
		SQLJob:               &sqljob,
		JobTimeout:           3000,
		UserAgent:            clientIP(conn.cfg.Service),
		Priority:             0,
		QueryTag:             queryTag,
	}

	request := jobRequest{
		JobDesc: &jd,
	}

	marshalStart := trace.start()
	jsonData, err := json.Marshal(request.properties())
	if err != nil {
		logger.Errorf("parse submit job request to json error: %v", err)
		return nil, err
	}
	if trace.enabled {
		trace.record(id.ID, "build_submit_request", marshalStart, "request_bytes", len(jsonData))
	}

	headers := make(map[string]string)
	headers["Content-Type"] = "application/json"
	headers["instanceName"] = conn.cfg.Instance
	headers["X-ClickZetta-Token"] = conn.token(ctx)
	submitHeaders, submitBody, err := conn.encodeSubmitRequest(headers, jsonData)
	if err != nil {
		return nil, err
	}

	// submit job with retry logic (aligned with Java CZStatement.submitJob)
	maxRetries := conn.getMaxRetries()
	sleepIntervalMs := 500
	var responseJson *fastjson.Value
	var stream []byte
	var lastErr error
	// sdk.job.timeout counts from the first submit, so the time the server
	// holds the submit is part of the limit.
	jobStart := time.Now()

	for tried := 1; tried <= maxRetries && !conn.jobIsCancelled(); tried++ {
		submitStart := trace.start()
		responseJson, stream, err = getHTTPResponseJSON(ctx, submitHeaders, string(SubmitJobRequestPath), conn, submitBody)
		if err != nil {
			if trace.enabled {
				trace.record(id.ID, "submit_job_error", submitStart, "attempt", tried, "error", err)
			}
			// The caller gave up: stop instead of retrying a request that
			// will fail the same way.
			if ctxErr := ctx.Err(); ctxErr != nil {
				finalResponse.Success = false
				finalResponse.Message = err.Error()
				return finalResponse, err
			}
			lastErr = err
			logger.WithContext(ctx).Errorf("submitJob exception, jobid: %v, tried %d/%d, error: %v", id.ID, tried, maxRetries, err)
			sleepIntervalMs = sleepWithBackoff(ctx, sleepIntervalMs)
			continue
		}

		errorCode := getResponseErrorCode(responseJson)
		status := ""
		if responseJson.Exists("status") && responseJson.Get("status").Exists("state") {
			status = strings.ReplaceAll(responseJson.Get("status").Get("state").String(), "\"", "")
		}
		if trace.enabled {
			trace.record(id.ID, "submit_job", submitStart, "attempt", tried, "status", status, "error_code", errorCode, "response_bytes", len(stream))
		}

		// CZLH-57015: need to regenerate jobId and re-execute (not just retry submit)
		if errorCode == errorCodeNeedReExecute {
			logger.WithContext(ctx).Infof("job %v got %s, need re-execute with new jobId", id.ID, errorCodeNeedReExecute)
			return finalResponse, &reExecuteError{jobID: id.ID, errorCode: errorCode}
		}

		// REQUEST_NOT_SUBMITTED: submit explicitly failed, retry
		if errorCode == errorCodeRequestNotSubmitted {
			logger.WithContext(ctx).Errorf("job submit not submitted, jobid: %v, tried %d/%d", id.ID, tried, maxRetries)
			sleepIntervalMs = sleepWithBackoff(ctx, sleepIntervalMs)
			continue
		}

		// JOB_ALREADY_EXIST: if first attempt, it's a real conflict; otherwise the previous submit actually went through
		if errorCode == errorCodeJobAlreadyExist {
			if tried == 1 {
				errMsg := fmt.Sprintf("job %s already exists, cannot resubmit", id.ID)
				logger.WithContext(ctx).Errorf("%s", errMsg)
				finalResponse.Success = false
				finalResponse.Message = errMsg
				return finalResponse, errors.New(errMsg)
			}
			// previous submit succeeded, go directly to poll result
			finalResponse, err = conn.retryGetResultSince(ctx, id, headers, sdkJobTimeout, jobStart, finalResponse, maxRetries)
			if err != nil {
				if isJobNotExistError(err) {
					logger.WithContext(ctx).Errorf("job %v not found during polling after JOB_ALREADY_EXIST, retrying submit (%d/%d)", id.ID, tried, maxRetries)
					sleepIntervalMs = sleepWithBackoff(ctx, sleepIntervalMs)
					continue
				}
				return finalResponse, err
			}
			return finalResponse, nil
		}

		if status == "SUCCEED" || status == "FAILED" || status == "CANCELLED" {
			// job finished immediately
			handleStart := trace.start()
			resp, err := conn.handleFinishedJob(status, id, finalResponse, stream, responseJson)
			if trace.enabled {
				trace.record(id.ID, "handle_finished_job", handleStart, "status", status)
			}
			return resp, err
		}

		if status == "QUEUEING" || status == "RUNNING" || status == "SETUP" {
			// job is running, poll for result
			finalResponse, err = conn.retryGetResultSince(ctx, id, headers, sdkJobTimeout, jobStart, finalResponse, maxRetries)
			if err != nil {
				// JOB_NOT_EXIST during polling: retry submit
				if isJobNotExistError(err) {
					logger.WithContext(ctx).Errorf("job %v not found during polling, retrying submit (%d/%d)", id.ID, tried, maxRetries)
					sleepIntervalMs = sleepWithBackoff(ctx, sleepIntervalMs)
					continue
				}
				return finalResponse, err
			}
			return finalResponse, nil
		}

		// unknown status or no status, retry
		logger.WithContext(ctx).Errorf("unexpected submit response for jobid: %v, status: %v, tried %d/%d", id.ID, status, tried, maxRetries)
		sleepIntervalMs = sleepWithBackoff(ctx, sleepIntervalMs)
	}

	// 作业已被取消，不再重试提交
	if conn.jobIsCancelled() {
		errMsg := fmt.Sprintf("job %s cancelled", id.ID)
		logger.WithContext(ctx).Infof("stop submitting job %v: cancelled", id.ID)
		finalResponse.Success = false
		finalResponse.Message = errMsg
		return finalResponse, errors.New(errMsg)
	}

	// all retries exhausted
	if lastErr != nil {
		finalResponse.Success = false
		finalResponse.Message = fmt.Sprintf("job %s failed after %d retries: %v", id.ID, maxRetries, lastErr)
		return finalResponse, lastErr
	}
	finalResponse.Success = false
	finalResponse.Message = fmt.Sprintf("job %s failed after %d retries", id.ID, maxRetries)
	return finalResponse, fmt.Errorf("job %s failed after %d retries", id.ID, maxRetries)
}

// reExecuteError signals that the job needs to be re-executed with a new jobId
type reExecuteError struct {
	jobID     string
	errorCode string
}

func (e *reExecuteError) Error() string {
	return fmt.Sprintf("job %s needs re-execute: %s", e.jobID, e.errorCode)
}

// jobNotExistError signals that the job was not found
type jobNotExistError struct {
	jobID string
}

func (e *jobNotExistError) Error() string {
	return fmt.Sprintf("job %s not found", e.jobID)
}

func isJobNotExistError(err error) bool {
	_, ok := err.(*jobNotExistError)
	return ok
}

// handleFinishedJob processes a job that finished immediately in the submit response
func (conn *ClickzettaConn) handleFinishedJob(status string, id jobId, finalResponse *execResponse, stream []byte, responseJson *fastjson.Value) (*execResponse, error) {
	logger.WithContext(conn.ctx).Infof("job finished immediately, jobid: %v, status: %v", id.ID, status)
	switch status {
	case "SUCCEED":
		finalResponse.Success = true
		finalResponse.Message = "job succeed, jobid: " + id.ID
		if err := json.Unmarshal(stream, &finalResponse.Data.HTTPResponseMessage); err != nil {
			logger.WithContext(conn.ctx).Errorf("parse job response error: %v", err)
			finalResponse.Success = false
			finalResponse.Message = err.Error()
			return finalResponse, err
		}
		return finalResponse, nil
	case "FAILED":
		finalResponse.Success = false
		finalResponse.Message = formatJobFailure(id.ID, responseJson)
		return finalResponse, errors.New(finalResponse.Message)
	case "CANCELLED":
		finalResponse.Success = false
		finalResponse.Message = "job cancelled, jobid: " + id.ID
		return finalResponse, errors.New(finalResponse.Message)
	default:
		finalResponse.Success = false
		finalResponse.Message = "unexpected job status: " + status
		return finalResponse, errors.New(finalResponse.Message)
	}
}

// isGetJobResultFailed checks if the get job result response indicates a temporary failure that should be retried
// Aligned with Java CZStatement.isGetJobResultFailed
func isGetJobResultFailed(responseJson *fastjson.Value) bool {
	if responseJson == nil {
		return true
	}
	errorCode := getResponseErrorCode(responseJson)
	return errorCode == errorCodeRequestNotSubmitted || errorCode == errorCodeRequestStatusUnknown
}

// retryGetResult polls for job result with retry and exponential backoff (aligned with Java retryGetResult)
func (conn *ClickzettaConn) retryGetResult(ctx context.Context, id jobId, headers map[string]string, timeout int, finalResponse *execResponse, maxRetries int) (*execResponse, error) {
	return conn.retryGetResultSince(ctx, id, headers, timeout, time.Now(), finalResponse, maxRetries)
}

// retryGetResultSince polls for the job result. timeout (seconds, 0 for no
// limit) is measured from startTime, which execInternal sets to the submit.
func (conn *ClickzettaConn) retryGetResultSince(ctx context.Context, id jobId, headers map[string]string, timeout int, startTime time.Time, finalResponse *execResponse, maxRetries int) (*execResponse, error) {
	trace := conn.newTimingTrace(ctx, nil)
	retryStart := trace.start()
	pollCount := 0
	if trace.enabled {
		defer func() {
			trace.record(id.ID, "retry_get_result_total", retryStart, "polls", pollCount)
		}()
	}
	account := clickzettaAccoount{UserId: 0}
	getJobReq := getJobResultRequest{
		Account:   &account,
		JobId:     &id,
		Offset:    0,
		UserAgent: "",
	}
	apiReq := apiGetJobRequest{
		GetJobResultReq: &getJobReq,
		UserAgent:       "",
	}
	jsonData, err := json.Marshal(apiReq.properties())
	if err != nil {
		finalResponse.Success = false
		finalResponse.Message = err.Error()
		return finalResponse, err
	}
	getJobURL, err := url.Parse(conn.cfg.Service + string(GetJobResultPath))
	if err != nil {
		finalResponse.Success = false
		finalResponse.Message = err.Error()
		return finalResponse, err
	}

	exceptionRetryCount := 0 // counts network/parsing errors
	pollInterval := initialJobPollInterval
	exceptionSleepMs := 50

	for {
		if err := ctx.Err(); err != nil {
			finalResponse.Success = false
			finalResponse.Message = err.Error()
			return finalResponse, err
		}
		// check timeout
		if conn.checkJobTimeout(timeout, startTime, id, headers) {
			logger.WithContext(ctx).Errorf("job timeout, jobid: %v", id.ID)
			finalResponse.Success = false
			finalResponse.Message = "job timeout, jobid: " + id.ID
			return finalResponse, driverTimeoutError{"job timeout, jobid: " + id.ID}
		}

		pollCount++

		postStart := trace.start()
		res, err := conn.internal.Post(ctx, getJobURL, headers, jsonData, 0)
		if err != nil {
			if trace.enabled {
				trace.record(id.ID, "get_job_post_error", postStart, "poll", pollCount, "error", err)
			}
			exceptionRetryCount++
			logger.WithContext(ctx).Errorf("get job result error, jobid: %v, exception retry %d/%d: %v", id.ID, exceptionRetryCount, maxRetries, err)
			if exceptionRetryCount > maxRetries {
				finalResponse.Success = false
				finalResponse.Message = err.Error()
				return finalResponse, err
			}
			exceptionSleepMs = sleepWithBackoff(ctx, exceptionSleepMs)
			continue
		}

		postElapsed := time.Duration(0)
		if trace.enabled {
			postElapsed = time.Since(postStart)
		}

		readStart := trace.start()
		stream, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			if trace.enabled {
				trace.record(id.ID, "get_job_read_error", readStart, "poll", pollCount, "error", err)
			}
			exceptionRetryCount++
			logger.WithContext(ctx).Errorf("read get job response error, jobid: %v, exception retry %d/%d: %v", id.ID, exceptionRetryCount, maxRetries, err)
			if exceptionRetryCount > maxRetries {
				finalResponse.Success = false
				finalResponse.Message = err.Error()
				return finalResponse, err
			}
			exceptionSleepMs = sleepWithBackoff(ctx, exceptionSleepMs)
			continue
		}

		readElapsed := time.Duration(0)
		if trace.enabled {
			readElapsed = time.Since(readStart)
		}

		parseStart := trace.start()
		responseJson, err := fastjson.ParseBytes(stream)
		if err != nil {
			if trace.enabled {
				trace.record(id.ID, "get_job_parse_error", parseStart, "poll", pollCount, "response_bytes", len(stream), "error", err)
			}
			exceptionRetryCount++
			logger.WithContext(ctx).Errorf("parse get job response error, jobid: %v, exception retry %d/%d: %v", id.ID, exceptionRetryCount, maxRetries, err)
			if exceptionRetryCount > maxRetries {
				finalResponse.Success = false
				finalResponse.Message = err.Error()
				return finalResponse, err
			}
			exceptionSleepMs = sleepWithBackoff(ctx, exceptionSleepMs)
			continue
		}

		// check for JOB_NOT_EXIST error - throw immediately, don't retry
		parseElapsed := time.Duration(0)
		if trace.enabled {
			parseElapsed = time.Since(parseStart)
		}
		errorCode := getResponseErrorCode(responseJson)
		if errorCode == errorCodeJobNotExist {
			logger.WithContext(ctx).Warnf("job %v not exists", id.ID)
			return finalResponse, &jobNotExistError{jobID: id.ID}
		}

		// check if response indicates temporary failure (REQUEST_NOT_SUBMITTED or REQUEST_STATUS_UNKNOWN)
		if isGetJobResultFailed(responseJson) {
			logger.WithContext(ctx).Infof("get job result failed (temporary), jobid: %v, errorCode: %v, poll attempt %d", id.ID, errorCode, pollCount)
			exceptionSleepMs = sleepWithBackoff(ctx, exceptionSleepMs)
			continue
		}

		if !responseJson.Exists("status") {
			logger.WithContext(ctx).Errorf("get job error, no status field, jobid: %v, response_bytes: %d", id.ID, len(stream))
			finalResponse.Success = false
			finalResponse.Message = "get job error: missing status field"
			// Not driver.ErrBadConn: the job is already submitted, and
			// database/sql would run the statement again on a new connection.
			return finalResponse, fmt.Errorf("get job error: missing status field, jobid: %s", id.ID)
		}

		if responseJson.Get("status").Exists("state") {
			status := strings.ReplaceAll(responseJson.Get("status").Get("state").String(), "\"", "")

			if status == "SUCCEED" {
				finalResponse.Success = true
				finalResponse.Message = "job succeed, jobid: " + id.ID
				unmarshalStart := trace.start()
				if err := json.Unmarshal(stream, &finalResponse.Data.HTTPResponseMessage); err != nil {
					if trace.enabled {
						trace.record(id.ID, "get_job_unmarshal_error", unmarshalStart, "poll", pollCount, "response_bytes", len(stream), "error", err)
					}
					finalResponse.Success = false
					finalResponse.Message = err.Error()
					return finalResponse, err
				}
				if trace.enabled {
					trace.record(id.ID, "get_job_poll", postStart, "poll", pollCount, "status", status, "error_code", errorCode, "post_us", postElapsed.Microseconds(), "read_us", readElapsed.Microseconds(), "parse_us", parseElapsed.Microseconds(), "unmarshal_us", time.Since(unmarshalStart).Microseconds(), "response_bytes", len(stream))
				}
				return finalResponse, nil
			}

			if status == "FAILED" {
				finalResponse.Success = false
				finalResponse.Message = formatJobFailure(id.ID, responseJson)
				return finalResponse, errors.New(finalResponse.Message)
			}

			if status == "CANCELLED" {
				finalResponse.Success = false
				finalResponse.Message = "job cancelled, jobid: " + id.ID
				return finalResponse, errors.New(finalResponse.Message)
			}

			// still running - reset exception retry count on successful poll
			exceptionRetryCount = 0
			elapsed := time.Since(startTime)
			logger.WithContext(ctx).Infof("job %v is running, status: %v, poll attempt %d, elapsed: %v", id.ID, status, pollCount, elapsed)
			if trace.enabled {
				trace.record(id.ID, "get_job_poll", postStart, "poll", pollCount, "status", status, "error_code", errorCode, "post_us", postElapsed.Microseconds(), "read_us", readElapsed.Microseconds(), "parse_us", parseElapsed.Microseconds(), "response_bytes", len(stream))
			}
		}

		pollInterval = waitForNextJobPoll(ctx, pollInterval, timeout, startTime)
	}
}

func (conn *ClickzettaConn) encodeSubmitRequest(headers map[string]string, body []byte) (map[string]string, []byte, error) {
	value := conn.cfg.Params["gzip_request"]
	if value == nil || !parseConfigBool(*value) {
		return headers, body, nil
	}

	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(body); err != nil {
		return nil, nil, fmt.Errorf("compress SQL submit request: %w", err)
	}
	if err := writer.Close(); err != nil {
		return nil, nil, fmt.Errorf("finish compressing SQL submit request: %w", err)
	}

	// Polling and cancellation reuse the original headers with plain JSON.
	compressedHeaders := maps.Clone(headers)
	compressedHeaders["Content-Encoding"] = "gzip"
	return compressedHeaders, compressed.Bytes(), nil
}

func GetHttpResponseMsgToJson(headers map[string]string, path string, connection *ClickzettaConn, jsonData []byte) (*fastjson.Value, []byte, error) {
	return getHTTPResponseJSON(connection.ctx, headers, path, connection, jsonData)
}

// getHTTPResponseJSON posts jsonData under ctx and parses the JSON response.
func getHTTPResponseJSON(ctx context.Context, headers map[string]string, path string, connection *ClickzettaConn, jsonData []byte) (*fastjson.Value, []byte, error) {
	url, err := url.Parse(connection.cfg.Service + path)
	if err != nil {
		logger.WithContext(connection.ctx).Errorf("GetHttpResponseMsgToJson error:%v", err)
		return nil, nil, err
	}
	res, err := connection.internal.Post(ctx, url, headers, jsonData, 0)

	if err != nil {
		logger.WithContext(connection.ctx).Errorf("GetHttpResponseMsgToJson  error: %v", err)
		return nil, nil, err
	}

	defer res.Body.Close()
	stream, err := io.ReadAll(res.Body)

	if err != nil {
		logger.WithContext(connection.ctx).Errorf("GetHttpResponseMsgToJson error: %v", err)
		return nil, nil, err
	}
	responseJson, err := fastjson.ParseBytes(stream)
	if err != nil {
		logger.WithContext(connection.ctx).Errorf("GetHttpResponseMsgToJson error: %v", err)
		return nil, nil, err
	}
	return responseJson, stream, nil
}

func (conn *ClickzettaConn) checkJobTimeout(timeout int, startTime time.Time, id jobId, headers map[string]string) bool {
	if timeout > 0 {
		if time.Now().Sub(startTime).Seconds() > float64(timeout) {
			err := conn.cancelJob(id, headers, cancelUserAgentByTimeout)
			if err != nil {
				logger.WithContext(conn.ctx).Errorf("cancel job error: %v", err)
			}
			return true
		}
	}
	return false
}

func (conn *ClickzettaConn) cancelJob(id jobId, headers map[string]string, userAgent string) error {
	account := clickzettaAccoount{
		UserId: 0,
	}
	cancelJobRequest := cancelJobRequest{
		Account:   &account,
		JobId:     &id,
		UserAgent: userAgent,
		Force:     false,
	}
	jsonValue, err := json.Marshal(cancelJobRequest.properties())
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("parse cancel job request to json error: %v", err)
		return err
	}
	url, err := url.Parse(conn.cfg.Service + string(CancelJobPath))
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("parses cancel job url path error: %v", err)
		return err
	}
	res, err := conn.internal.Post(conn.ctx, url, headers, jsonValue, 0)
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("cancel job error: %v", err)
		return err
	}
	defer res.Body.Close()
	return nil
}

// authHeaders 构造访问 lakehouse 接口所需的公共请求头
func (conn *ClickzettaConn) authHeaders() map[string]string {
	headers := make(map[string]string)
	headers["Content-Type"] = "application/json"
	headers["instanceName"] = conn.cfg.Instance
	headers["X-ClickZetta-Token"] = conn.token(conn.ctx)
	return headers
}

// resolveCancelUserAgent 在外部调用未指定 user agent 时回落到默认值
func resolveCancelUserAgent(userAgent string) string {
	if strings.TrimSpace(userAgent) == "" {
		return cancelUserAgentByUser
	}
	return userAgent
}

func (conn *ClickzettaConn) setCurrentJob(id jobId) {
	conn.jobMu.Lock()
	defer conn.jobMu.Unlock()
	conn.currentJobId = &id
	conn.jobCancelled = false
}

// markJobCancelled 仅在被取消的正是本连接当前执行的 job 时置位，
// 用于及时中止提交重试（对齐 Java CZStatement.cancel）
func (conn *ClickzettaConn) markJobCancelled(jobID string) {
	conn.jobMu.Lock()
	defer conn.jobMu.Unlock()
	if conn.currentJobId != nil && conn.currentJobId.ID == jobID {
		conn.jobCancelled = true
	}
}

// jobIsCancelled 返回本连接当前执行的 job 是否已被取消
func (conn *ClickzettaConn) jobIsCancelled() bool {
	conn.jobMu.Lock()
	defer conn.jobMu.Unlock()
	return conn.jobCancelled
}

func (conn *ClickzettaConn) clearCurrentJob() {
	conn.jobMu.Lock()
	defer conn.jobMu.Unlock()
	conn.currentJobId = nil
}

// cancelJobAndMark 发出取消请求，仅在请求成功后才认为作业已取消
func (conn *ClickzettaConn) cancelJobAndMark(id jobId, userAgent string) error {
	if err := conn.cancelJob(id, conn.authHeaders(), resolveCancelUserAgent(userAgent)); err != nil {
		return err
	}
	conn.markJobCancelled(id.ID)
	return nil
}

// Cancel 取消该连接上正在执行的 job。userAgent 会作为 cancelJob 请求的
// user_agent 字段上报，传空字符串时使用默认值 gosdk_by_user。
// 连接上没有正在执行的 job 时返回错误。
func (conn *ClickzettaConn) Cancel(userAgent string) error {
	conn.jobMu.Lock()
	id := conn.currentJobId
	conn.jobMu.Unlock()
	if id == nil {
		return errors.New("no running job on this connection")
	}
	return conn.cancelJobAndMark(*id, userAgent)
}

// CancelJob 取消指定的 job。userAgent 会作为 cancelJob 请求的 user_agent 字段
// 上报，传空字符串时使用默认值 gosdk_by_user。
func (conn *ClickzettaConn) CancelJob(jobID string, userAgent string) error {
	id := jobId{
		ID:         jobID,
		Workspace:  conn.cfg.Workspace,
		InstanceId: 0,
	}
	return conn.cancelJobAndMark(id, userAgent)
}

func formatJobId() string {
	return getRequestIDGenerator().generate()
}

func (conn *ClickzettaConn) Begin() (driver.Tx, error) {
	return conn.BeginTx(conn.ctx, driver.TxOptions{})
}

func (conn *ClickzettaConn) BeginTx(
	ctx context.Context,
	opts driver.TxOptions) (
	driver.Tx, error) {
	logger.WithContext(ctx).Infof("BeginTx: %#v", opts)
	if conn.internal == nil {
		return nil, driver.ErrBadConn
	}
	return &clickzettaTx{conn, ctx}, nil
}

func (conn *ClickzettaConn) cleanup() {
	logger.WithContext(conn.ctx).Infof("cleanup")
	if err := conn.internal.Close(); err != nil {
		logger.WithContext(conn.ctx).Errorf("failed to close internal client: %v", err)
	}
	conn.cfg = nil
	conn.ctx = nil
}

func (conn *ClickzettaConn) Close() (err error) {
	logger.WithContext(conn.ctx).Infof("Close")
	defer conn.cleanup()
	return nil
}

// SetSchema sets the current schema for the connection
func (conn *ClickzettaConn) SetSchema(schema string) {
	conn.cfg.Schema = schema
}

// GetSchema returns the current schema of the connection
func (conn *ClickzettaConn) GetSchema() string {
	return conn.cfg.Schema
}

// SetCatalog sets the current catalog for the connection
func (conn *ClickzettaConn) SetCatalog(catalog string) {
	if conn.cfg.Params == nil {
		conn.cfg.Params = make(map[string]*string)
	}
	conn.cfg.Params["catalog"] = &catalog
}

// GetCatalog returns the current catalog of the connection
func (conn *ClickzettaConn) GetCatalog() string {
	if conn.cfg.Params == nil {
		return conn.cfg.Workspace
	}
	if v, ok := conn.cfg.Params["catalog"]; ok && v != nil {
		return *v
	}
	return conn.cfg.Workspace
}

func (conn *ClickzettaConn) PrepareContext(
	ctx context.Context,
	query string) (
	driver.Stmt, error) {
	logger.WithContext(ctx).Debugf("PrepareContext: query_length=%d", len(query))
	if conn.internal == nil {
		return nil, driver.ErrBadConn
	}
	stmt := &ClickzettaStmt{
		conn:  conn,
		query: query,
	}
	return stmt, nil
}

func (std *ClickzettaConn) CheckNamedValue(nv *driver.NamedValue) error { return nil }

var _ driver.NamedValueChecker = (*ClickzettaConn)(nil)

func (conn *ClickzettaConn) ExecContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue) (
	driver.Result, error) {
	logger.WithContext(ctx).Debugf("ExecContext: query_length=%d, args_count=%d", len(query), len(args))
	if conn.internal == nil {
		return nil, driver.ErrBadConn
	}
	if mode, ok := conn.volumeTransferMode(ctx, query); ok {
		transfer, err := runVolumeTransfer(ctx, conn.volumeExec, query, args, mode)
		if err != nil {
			return nil, err
		}
		return &clickzettaResult{
			queryID: transfer.JobID,
			status:  queryStatus(QueryStatusComplete),
		}, nil
	}
	data, err := conn.exec(ctx, query, true, false, false, args)
	if err != nil {
		logger.WithContext(ctx).Errorf("exec sql failed, query_length=%d, args_count=%d, error=%v", len(query), len(args), err)
		result := &clickzettaResult{
			queryID: dataJobID(data),
			status:  queryStatus(QueryFailed),
			err:     err,
		}
		return result, err
	}
	result := &clickzettaResult{
		queryID: data.Data.JobId,
	}
	if data.Success {
		result.status = queryStatus(QueryStatusComplete)
		result.err = nil
	} else {
		result.status = queryStatus(QueryFailed)
		result.err = errors.New(data.Message)
	}

	return result, nil
}

// QueryContext runs query and returns its rows. A PUT or GET statement is
// carried out as a file transfer and returns one row per file.
func (conn *ClickzettaConn) QueryContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue) (
	driver.Rows, error) {
	if conn.internal == nil {
		return nil, driver.ErrBadConn
	}
	if mode, ok := conn.volumeTransferMode(ctx, query); ok {
		transfer, err := runVolumeTransfer(ctx, conn.volumeExec, query, args, mode)
		if err != nil {
			return nil, err
		}
		return transfer.rows(), nil
	}
	return conn.queryWithoutTransfer(ctx, query, args)
}

// volumeTransferMode reports whether the statement execInternal would run for
// query is a PUT or GET, and the escape mode to transfer it with. A mode that
// does not resolve is left to the regular path, which reports it.
func (conn *ClickzettaConn) volumeTransferMode(ctx context.Context, query string) (sqlEscapeMode, bool) {
	mode, err := conn.stringEscapeMode(GetDriverFlags(ctx))
	if err != nil {
		return "", false
	}
	statements := splitSQL(query, mode)
	if len(statements) == 0 {
		return "", false
	}
	return mode, isVolumeTransferStatement(statements[len(statements)-1])
}

// isVolumeTransferStatement reports whether statement, after leading space and
// comments, starts with the keyword PUT or GET followed by white space.
func isVolumeTransferStatement(statement string) bool {
	s := strings.TrimSpace(statement)
	for {
		switch {
		case strings.HasPrefix(s, "--"):
			newline := strings.IndexByte(s, '\n')
			if newline < 0 {
				return false
			}
			s = strings.TrimSpace(s[newline+1:])
		case strings.HasPrefix(s, "/*"):
			end := strings.Index(s[2:], "*/")
			if end < 0 {
				return false
			}
			s = strings.TrimSpace(s[end+4:])
		default:
			if len(s) < 4 || !unicode.IsSpace(rune(s[3])) {
				return false
			}
			return strings.EqualFold(s[:3], "put") || strings.EqualFold(s[:3], "get")
		}
	}
}

// volumeExec is the volumeExecFunc of PUT and GET: it submits query without
// the transfer interception and returns the first column of the first row.
func (conn *ClickzettaConn) volumeExec(ctx context.Context, query string, args []driver.NamedValue) (string, string, error) {
	rows, err := conn.queryWithoutTransfer(ctx, query, args)
	if err != nil {
		return "", "", err
	}
	defer rows.Close()
	jobID := ""
	if r, ok := rows.(*clickzettaRows); ok {
		jobID = r.queryID
	}
	columns := rows.Columns()
	if len(columns) == 0 {
		return "", jobID, fmt.Errorf("job %s returned no result columns", jobID)
	}
	dest := make([]driver.Value, len(columns))
	if err := rows.Next(dest); err != nil {
		if errors.Is(err, io.EOF) {
			return "", jobID, fmt.Errorf("job %s returned no result rows", jobID)
		}
		return "", jobID, err
	}
	switch v := dest[0].(type) {
	case string:
		return v, jobID, nil
	case []byte:
		return string(v), jobID, nil
	default:
		return "", jobID, fmt.Errorf("job %s returned %T in the first column, want a string", jobID, dest[0])
	}
}

// queryWithoutTransfer is QueryContext without the PUT/GET interception: a
// PUT or GET returns the server's outcome row as is.
func (conn *ClickzettaConn) queryWithoutTransfer(
	ctx context.Context,
	query string,
	args []driver.NamedValue) (
	driver.Rows, error) {
	diagnostics := conn.newQueryDiagnostics(ctx)
	diagnostics.log.Debugf("QueryContext: query_length=%d, args_count=%d", len(query), len(args))
	if conn.internal == nil {
		return nil, driver.ErrBadConn
	}
	queryStart := diagnostics.trace.start()
	queryJobID := ""
	if diagnostics.trace.enabled {
		defer func() {
			diagnostics.trace.record(queryJobID, "query_context_total", queryStart)
		}()
	}
	execStart := diagnostics.trace.start()
	data, err := conn.exec(ctx, query, false, false, false, args)
	queryJobID = dataJobID(data)
	if diagnostics.trace.enabled {
		diagnostics.trace.record(queryJobID, "query_exec", execStart)
	}
	if err != nil {
		diagnostics.log.Errorf("exec sql error: %v", err)
		return nil, err
	}
	status := queryStatus("")
	if data.Success {
		status = QueryStatusComplete
	} else {
		return nil, &ClickzettaError{
			Message:  data.Message,
			SQLState: "FAILED",
			QueryID:  data.Data.JobId,
		}
	}
	rows := &clickzettaRows{
		queryID:     data.Data.JobId,
		status:      status,
		err:         nil,
		cn:          conn,
		response:    data,
		diagnostics: diagnostics,
	}
	initStart := diagnostics.trace.start()
	err = rows.response.Data.init(diagnostics)
	if diagnostics.trace.enabled {
		diagnostics.trace.record(data.Data.JobId, "query_data_init", initStart, "data_type", rows.response.Data.DataType, "schema_columns", len(rows.response.Data.Schema))
	}
	if err != nil {
		diagnostics.log.Errorf("init response data struct error: %v", err)
		return nil, err
	}

	return rows, nil
}

func dataJobID(data *execResponse) string {
	if data == nil {
		return ""
	}
	return data.Data.JobId
}

func (conn *ClickzettaConn) QueryArrowStream(ctx context.Context, query string, args []driver.NamedValue) (array.RecordReader, error) {
	diagnostics := conn.newQueryDiagnostics(ctx)
	diagnostics.log.Debugf("QueryArrowStream: query_length=%d, args_count=%d", len(query), len(args))
	if conn.internal == nil {
		return nil, driver.ErrBadConn
	}
	data, err := conn.exec(ctx, query, false, false, false, args)
	if err != nil {
		diagnostics.log.Errorf("exec sql error: %v", err)
		return nil, err
	}
	if !data.Success {
		return nil, &ClickzettaError{
			Message:  data.Message,
			SQLState: "FAILED",
			QueryID:  data.Data.JobId,
		}
	}

	err = data.Data.init(diagnostics)
	if err != nil {
		diagnostics.log.Errorf("init response data error: %v", err)
		return nil, err
	}

	// Use LazyStreamingReader for File type
	if data.Data.DataType == File {
		urls := data.Data.GetFileURLs()
		if len(urls) == 0 {
			// Return empty reader instead of error for empty result set
			return NewEmptyRecordReaderFromFields(data.Data.Schema), nil
		}
		lazyReader, err := NewLazyStreamingReader(urls)
		if err != nil {
			logger.WithContext(ctx).Errorf("create lazy streaming reader error: %v", err)
			return nil, err
		}
		return lazyReader, nil
	}

	// Use LazyMemoryReader for Memory type
	chunks := data.Data.GetMemoryDataChunks()
	if len(chunks) == 0 {
		// Return empty reader instead of error for empty result set
		return NewEmptyRecordReaderFromFields(data.Data.Schema), nil
	}
	memoryReader, err := NewLazyMemoryReader(chunks)
	if err != nil {
		logger.WithContext(ctx).Errorf("create lazy memory reader error: %v", err)
		return nil, err
	}

	return memoryReader, nil
}

func (conn *ClickzettaConn) queryContextInternal(
	ctx context.Context,
	query string,
	args []driver.NamedValue) (
	driver.Rows, error) {
	logger.WithContext(ctx).Debugf("queryContextInternal: query_length=%d, args_count=%d", len(query), len(args))
	return nil, nil
}

func (conn *ClickzettaConn) Prepare(query string) (driver.Stmt, error) {
	return conn.PrepareContext(conn.ctx, query)
}

func (conn *ClickzettaConn) Exec(
	query string,
	args []driver.Value) (
	driver.Result, error) {
	return conn.ExecContext(conn.ctx, query, toNamedValues(args))
}

func (conn *ClickzettaConn) Query(
	query string,
	args []driver.Value) (
	driver.Rows, error) {
	return conn.QueryContext(conn.ctx, query, toNamedValues(args))
}

func (conn *ClickzettaConn) Ping(ctx context.Context) error {
	logger.WithContext(ctx).Infoln("Ping")
	_, err := conn.exec(ctx, "select 1", false, false, false, nil)
	return err
}

func (conn *ClickzettaConn) CreateBulkloadStream(option BulkloadOptions) (*BulkloadStream, error) {
	if option.Operation == "" {
		option.Operation = APPEND
	}
	createBulkloadStreamReq := ingestion.CreateBulkLoadStreamRequest{}
	account := ingestion.Account{}
	userIdent := ingestion.UserIdentifier{}
	userIdent.InstanceId = 0
	userIdent.Workspace = conn.cfg.Workspace
	userIdent.UserName = conn.cfg.UserName
	account.UserIdent = &userIdent
	account.Token = conn.token(conn.ctx)
	createBulkloadStreamReq.Account = &account
	tableIdentifier := ingestion.TableIdentifier{}
	tableIdentifier.SchemaName = conn.cfg.Schema
	tableIdentifier.TableName = option.Table
	tableIdentifier.Workspace = conn.cfg.Workspace
	tableIdentifier.InstanceId = 0
	createBulkloadStreamReq.Identifier = &tableIdentifier
	// Bulkload v2 always creates APPEND stream; the actual operation
	// (APPEND/UPSERT/OVERWRITE) is handled at commit time via SQL.
	createBulkloadStreamReq.Operation = ingestion.BulkLoadStreamOperation_BL_APPEND
	if option.PartitionSpec != "" {
		createBulkloadStreamReq.PartitionSpec = option.PartitionSpec
	}
	if option.RecordKeys != nil {
		createBulkloadStreamReq.RecordKeys = option.RecordKeys
	}
	if option.PreferInternalEndpoint {
		createBulkloadStreamReq.PreferInternalEndpoint = true
	}
	gateWayRes, err := conn.GateWayCall(&createBulkloadStreamReq, ingestion.MethodEnum_CREATE_BULK_LOAD_STREAM_V2)
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("create bulkload stream error: %v", err)
		return nil, err
	}
	val, err := gateWayRes.StringBytes()
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("create bulkload stream error: %v", err)
		return nil, err
	}

	reader := bytes.NewReader(val)
	createBLSRes := ingestion.CreateBulkLoadStreamResponse{}
	err = gatewayUnmarshaler.Unmarshal(reader, &createBLSRes)
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("create bulkload stream error: %v", err)
		return nil, err
	}
	if createBLSRes.GetStatus().GetCode() != 0 {
		logger.WithContext(conn.ctx).Errorf("create bulkload stream error: %v", gateWayRes.String())
		return nil, errors.New(gateWayRes.String())
	}
	conn.cfg.InstanceId = createBLSRes.GetInfo().GetIdentifier().GetInstanceId()
	BMD := BulkloadMetadata{}
	BMD.InstanceId = createBLSRes.GetInfo().GetIdentifier().GetInstanceId()
	BMD.StreamInfo = createBLSRes.GetInfo()
	table := CZTable{
		TableName:  option.Table,
		SchemaName: conn.cfg.Schema,
		TableMeta:  createBLSRes.GetInfo().GetStreamSchema(),
		Schema:     make(map[string]*util.DataType),
	}
	for _, field := range table.TableMeta.GetDataFields() {
		table.Schema[field.GetName()] = field.GetType()
	}
	BMD.Table = table
	commitOpt := BulkloadCommitOptions{}
	commitOpt.Workspace = conn.cfg.Workspace
	commitOpt.VirtualCluster = conn.cfg.VirtualCluster

	bulkloadStream := BulkloadStream{}
	bulkloadStream.MetaData = &BMD
	bulkloadStream.Connection = conn
	bulkloadStream.CommitOptions = &commitOpt
	bulkloadStream.Closed = false
	bulkloadStream.StreamOptions = &option

	return &bulkloadStream, nil
}

// gatewayUnmarshaler decodes gateway responses. Unknown fields are ignored so
// that fields a newer server adds do not break older clients.
var gatewayUnmarshaler = jsonpb.Unmarshaler{AllowUnknownFields: true}

func (conn *ClickzettaConn) GateWayCall(message proto.Message, method ingestion.MethodEnum) (*fastjson.Value, error) {
	getwayReq := ingestion.GatewayRequest{}
	getwayReq.MethodEnumValue = int32(method)
	marshaler := jsonpb.Marshaler{OrigName: true}
	jsonValue, err := marshaler.MarshalToString(message)
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("json format message error: %v", err)
		return nil, err
	}
	getwayReq.Message = jsonValue
	getwayReqMes, err := marshaler.MarshalToString(&getwayReq)
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("json format gateway request error: %v", err)
		return nil, err
	}
	headers := make(map[string]string)
	headers["Content-Type"] = "application/json"
	headers["instanceName"] = conn.cfg.Instance
	headers["X-ClickZetta-Token"] = conn.token(conn.ctx)
	jsonResponse, _, err := GetHttpResponseMsgToJson(headers, string(GETWAYPATH), conn, []byte(getwayReqMes))
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("gateway call error: %v", err)
		return nil, err
	}
	if !jsonResponse.Exists("status") {
		logger.WithContext(conn.ctx).Errorf("gateway call error: %v", jsonResponse.String())
		return nil, errors.New("gateway call error: response has no status: " + jsonResponse.String())
	}
	gateWayStatus := ingestion.GateWayResponseStatus{}
	reader := strings.NewReader(jsonResponse.Get("status").String())
	err = gatewayUnmarshaler.Unmarshal(reader, &gateWayStatus)
	if err != nil {
		logger.WithContext(conn.ctx).Errorf("gateway call error: %v", err)
		return nil, err
	}
	if gateWayStatus.Code == ingestion.Code_SUCCESS {
		return jsonResponse.Get("message"), nil
	} else {
		logger.WithContext(conn.ctx).Errorf("gateway call error: %v", jsonResponse.String())
		return nil, errors.New("gateway call error: " + jsonResponse.String())
	}

}

func connect(dsn string) (*ClickzettaConn, error) {
	ctx := context.TODO()
	config, err := ParseDSN(dsn)
	if err != nil {
		logger.Errorf("Parse DSN string error:%v", err)
		return nil, fmt.Errorf("parse DSN string error:%v", err.Error())
	}
	conn, err := buildClickzettaConn(ctx, *config)
	if err != nil {
		logger.WithContext(ctx).Errorf("build clickzetta conn error: %v", err)
		return nil, err
	}
	return conn, nil
}

func buildClickzettaConn(ctx context.Context, config Config) (*ClickzettaConn, error) {
	// Connector.Connect's ctx only bounds connection setup; detach conn.ctx from
	// it so canceling or expiring the opening request cannot poison pooled reuse
	// (token refresh, cancelJob, GateWayCall, etc.).
	config.Params = maps.Clone(config.Params) // SetCatalog only changes this connection.
	conn := &ClickzettaConn{
		ctx:           context.Background(),
		cfg:           &config,
		arrowMetadata: &arrowColumnMetadataCache{},
	}

	transport := newHTTPTransport()
	cli := &httpClient{
		transport: transport,
	}

	cli.client = &http.Client{Transport: transport}
	conn.internal = cli

	// If token is already provided (via magic_token), skip login
	if config.Token != "" {
		return conn, nil
	}

	conn.tokenRefresh = defaultTokenRefresh
	if v, ok := config.Params["token_expire_time_ms"]; ok && v != nil {
		ms, err := strconv.ParseInt(*v, 10, 64)
		if err != nil || ms <= 0 {
			return nil, fmt.Errorf("invalid token_expire_time_ms %q: want a positive number of milliseconds", *v)
		}
		conn.tokenRefresh = time.Duration(ms) * time.Millisecond
	}
	token, err := conn.login(ctx)
	if err != nil {
		return nil, err
	}
	conn.cfg.Token = token
	conn.tokenAt = time.Now()
	return conn, nil
}

// token returns the token for the next request, logging in again first when
// the refresh period has passed. As in JDBC, a failed refresh is logged and
// the current token is kept; the next attempt waits another period.
func (conn *ClickzettaConn) token(ctx context.Context) string {
	conn.tokenMu.Lock()
	defer conn.tokenMu.Unlock()
	if conn.tokenRefresh > 0 && time.Since(conn.tokenAt) >= conn.tokenRefresh {
		conn.tokenAt = time.Now()
		if token, err := conn.login(ctx); err != nil {
			logger.WithContext(ctx).Errorf("failed to refresh token, keeping the current one: %v", err)
		} else {
			conn.cfg.Token = token
		}
	}
	return conn.cfg.Token
}

// login calls loginSingle and returns a session token. When a PAT is set it
// sends {accessToken, instanceName}; otherwise it sends {username, password,
// instanceName}, as JDBC does.
func (conn *ClickzettaConn) login(ctx context.Context) (string, error) {
	config := conn.cfg
	loginPrarams := make(map[string]string)
	if config.PAT != "" {
		loginPrarams["accessToken"] = config.PAT
	} else {
		loginPrarams["username"] = config.UserName
		loginPrarams["password"] = config.Password
	}
	loginPrarams["instanceName"] = config.Instance

	url, _ := url.Parse(config.Service + string(GetTokenPath))
	jsonValue, err := json.Marshal(loginPrarams)
	if err != nil {
		logger.WithContext(ctx).Errorf("json format login parmams error: %v", err)
		return "", err
	}
	headers := make(map[string]string)
	headers["Content-Type"] = "application/json"

	res, err := conn.internal.Post(ctx, url, headers, jsonValue, 0)
	if err != nil {
		logger.WithContext(ctx).Errorf("login error: %v", err)
		return "", err
	}

	defer res.Body.Close()
	stream, err := io.ReadAll(res.Body)
	if err != nil {
		logger.WithContext(ctx).Errorf("read login response error: %v", err)
		return "", err
	}
	body, err := fastjson.ParseBytes(stream)
	if err != nil {
		logger.WithContext(ctx).Errorf("parse login response to json error: %v", err)
		return "", err
	}
	if body.Exists("data") && body.Get("data").Exists("token") {
		return strings.ReplaceAll(body.Get("data").Get("token").String(), "\"", ""), nil
	} else {
		// the server explains login failures (bad credentials, unknown instance) in the
		// response body; surface that reason instead of dumping the raw body, which may
		// carry a token on other code paths.
		err = errors.New("login failed: " + formatLoginFailure(body))
		logger.WithContext(ctx).Errorf("login error: %v, response_bytes: %d", err, len(stream))
		return "", err
	}
}

// parsePrefixHint parses one SQL parameter written before the statement, in
// the form `name=value` or, as in JDBC, `SET name=value`. Only the first '='
// separates the name from the value, and blanks around both are dropped.
func parsePrefixHint(hint string) (key, value string, err error) {
	s := strings.TrimSpace(hint)
	if len(s) > 4 && strings.EqualFold(s[:3], "set") && (s[3] == ' ' || s[3] == '\t' || s[3] == '\n' || s[3] == '\r') {
		s = strings.TrimSpace(s[4:])
	}
	key, value, found := strings.Cut(s, "=")
	key = strings.TrimSpace(key)
	if !found || key == "" {
		// The text may hold credentials, so only its length is reported.
		return "", "", fmt.Errorf("only the last statement may be SQL; the statements before it must be <name>=<value> settings (got %d characters that are not one)", len(s))
	}
	return key, strings.TrimSpace(value), nil
}

// unquotePrefixValue removes one pair of matching single or double quotes
// around a prefix setting value, as JDBC does for SET query_tag. A value that
// is not wrapped in a matching pair is returned unchanged.
func unquotePrefixValue(value string) string {
	if len(value) >= 2 {
		first, last := value[0], value[len(value)-1]
		if first == last && (first == '\'' || first == '"') {
			return value[1 : len(value)-1]
		}
	}
	return value
}

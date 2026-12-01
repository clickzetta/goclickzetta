package goclickzetta

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
)

// volumeExecFunc submits query without PUT/GET interception and returns the
// first column of the first result row, which for PUT and GET is the
// VolumeFileTransferOutcome JSON, together with the job id.
type volumeExecFunc func(ctx context.Context, query string, args []driver.NamedValue) (outcomeJSON string, jobID string, err error)

const (
	volumeCommandPut = "PUT"
	volumeCommandGet = "GET"

	// volumeNextMarkerFlag carries the GET pagination marker to the server.
	volumeNextMarkerFlag = "cz.sql.volume.file.transfer.next.marker"
	// maxVolumeTransferRounds bounds the number of GET pages.
	maxVolumeTransferRounds = 1000
	// maxVolumeTransferConcurrency bounds parallel uploads and downloads.
	maxVolumeTransferConcurrency = 8

	volumeTransferSucceed = "SUCCEED"
	volumeTransferFailed  = "FAILED"
)

// volumeTransferStatus mirrors VolumeFileTransferOutcome.Status.
type volumeTransferStatus string

const (
	volumeStatusSuccess  volumeTransferStatus = "SUCCESS"
	volumeStatusFailed   volumeTransferStatus = "FAILED"
	volumeStatusContinue volumeTransferStatus = "CONTINUE"
)

// UnmarshalJSON accepts the enum name, which is what proto3 JSON emits, and
// the enum number as a fallback.
func (s *volumeTransferStatus) UnmarshalJSON(data []byte) error {
	var name string
	if err := json.Unmarshal(data, &name); err == nil {
		*s = volumeTransferStatus(strings.ToUpper(name))
		return nil
	}
	var number int
	if err := json.Unmarshal(data, &number); err != nil {
		return fmt.Errorf("invalid volume transfer status %s", data)
	}
	switch number {
	case 0:
		*s = volumeStatusSuccess
	case 1:
		*s = volumeStatusFailed
	case 2:
		*s = volumeStatusContinue
	default:
		return fmt.Errorf("invalid volume transfer status %d", number)
	}
	return nil
}

type volumeTransferOption struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type volumeTransferRequest struct {
	Command          string                 `json:"command"`
	LocalPaths       []string               `json:"localPaths"`
	VolumeIdentifier string                 `json:"volumeIdentifier"`
	Subdirectory     string                 `json:"subdirectory"`
	File             string                 `json:"file"`
	Options          []volumeTransferOption `json:"options"`
}

// volumeTransferOutcome is the JSON form of VolumeFileTransferOutcome.
type volumeTransferOutcome struct {
	Status  volumeTransferStatus  `json:"status"`
	Error   string                `json:"error"`
	Request volumeTransferRequest `json:"request"`
	Ticket  struct {
		PresignedUrls []string `json:"presignedUrls"`
		// Paths holds the volume file each local path goes to, in the same
		// order as PresignedUrls.
		Paths []string `json:"paths"`
	} `json:"ticket"`
	NextMarker string `json:"nextMarker"`
}

func parseVolumeTransferOutcome(data string) (*volumeTransferOutcome, error) {
	if strings.TrimSpace(data) == "" {
		return nil, errors.New("file transfer statement returned an empty outcome")
	}
	var outcome volumeTransferOutcome
	if err := json.Unmarshal([]byte(data), &outcome); err != nil {
		return nil, fmt.Errorf("parse file transfer outcome: %w", err)
	}
	switch outcome.Status {
	case "":
		// proto3 JSON omits the zero value.
		outcome.Status = volumeStatusSuccess
	case volumeStatusSuccess, volumeStatusFailed, volumeStatusContinue:
	default:
		return nil, fmt.Errorf("unknown file transfer status %q", outcome.Status)
	}
	outcome.Request.Command = strings.ToUpper(strings.TrimSpace(outcome.Request.Command))
	return &outcome, nil
}

// volumeTransferResult holds the rows of a PUT or GET and the job id of the
// statement the caller submitted.
type volumeTransferResult struct {
	JobID   string
	Command string
	Rows    [][]driver.Value
}

var volumeTransferColumns = []string{"source", "target", "source_size", "target_size", "status"}

// rows returns the transfer result as an in-memory driver.Rows.
func (r *volumeTransferResult) rows() driver.Rows {
	return &volumeTransferRows{rows: r.Rows}
}

type volumeTransferRows struct {
	rows [][]driver.Value
	pos  int
}

func (r *volumeTransferRows) Columns() []string {
	return append([]string(nil), volumeTransferColumns...)
}

func (r *volumeTransferRows) Close() error { return nil }

func (r *volumeTransferRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.pos])
	r.pos++
	return nil
}

// volumeFileFailure records one file that could not be transferred.
type volumeFileFailure struct {
	source string
	target string
	jobID  string
	err    error
}

func volumeFailuresError(command string, failures []volumeFileFailure, total int) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s failed for %d of %d files:", command, len(failures), total)
	for _, f := range failures {
		fmt.Fprintf(&b, " [%s -> %s, %s job %s: %v]", f.source, f.target, command, f.jobID, f.err)
	}
	return errors.New(b.String())
}

// runVolumeTransfer submits a PUT or GET statement through exec and carries
// out the file transfer the server describes in its outcome. query and args
// are the statement exactly as the caller passed them; mode is the escape mode
// that execInternal resolves for the same statement.
func runVolumeTransfer(ctx context.Context, exec volumeExecFunc, query string, args []driver.NamedValue, mode sqlEscapeMode) (*volumeTransferResult, error) {
	mode, err := validateStringEscapeMode(string(mode))
	if err != nil {
		return nil, err
	}
	outcomeJSON, jobID, err := exec(ctx, query, args)
	if err != nil {
		return nil, err
	}
	outcome, err := parseVolumeTransferOutcome(outcomeJSON)
	if err != nil {
		return nil, fmt.Errorf("job %s: %w", jobID, err)
	}
	result := &volumeTransferResult{JobID: jobID, Command: outcome.Request.Command}
	switch outcome.Request.Command {
	case volumeCommandPut:
		result.Rows, err = runVolumePut(ctx, exec, query, mode, outcome, jobID)
	case volumeCommandGet:
		result.Rows, err = runVolumeGet(ctx, exec, query, args, outcome, jobID)
	default:
		return nil, fmt.Errorf("job %s returned unsupported file transfer command %q", jobID, outcome.Request.Command)
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}

func runVolumePut(ctx context.Context, exec volumeExecFunc, query string, mode sqlEscapeMode, outcome *volumeTransferOutcome, jobID string) ([][]driver.Value, error) {
	switch outcome.Status {
	case volumeStatusFailed:
		return nil, fmt.Errorf("PUT job %s failed: %s", jobID, outcome.Error)
	case volumeStatusContinue:
		// The local paths name directories. Expand them and submit a PUT that
		// lists the files, keeping the prefix settings of the original query.
		putSQL, err := buildVolumePutSQL(&outcome.Request, mode)
		if err != nil {
			return nil, fmt.Errorf("PUT job %s: %w", jobID, err)
		}
		statements := splitSQL(query, mode)
		if len(statements) > 1 {
			putSQL = strings.Join(statements[:len(statements)-1], ";") + ";" + putSQL
		}
		// The regenerated statement carries the paths the server already
		// resolved, so the original bindings have no placeholder to fill.
		outcomeJSON, nextJobID, err := exec(ctx, putSQL, nil)
		if err != nil {
			return nil, err
		}
		next, err := parseVolumeTransferOutcome(outcomeJSON)
		if err != nil {
			return nil, fmt.Errorf("PUT job %s: %w", nextJobID, err)
		}
		if next.Request.Command != volumeCommandPut {
			return nil, fmt.Errorf("PUT job %s returned file transfer command %q", nextJobID, next.Request.Command)
		}
		switch next.Status {
		case volumeStatusFailed:
			return nil, fmt.Errorf("PUT job %s failed: %s", nextJobID, next.Error)
		case volumeStatusContinue:
			return nil, fmt.Errorf("PUT job %s asked to expand local paths again", nextJobID)
		}
		return uploadVolumeFiles(ctx, next, nextJobID)
	default:
		return uploadVolumeFiles(ctx, outcome, jobID)
	}
}

// volumePutTarget names the volume file a local file goes to when the server
// does not list it in ticket.paths, as JDBC does.
func volumePutTarget(req *volumeTransferRequest, localPath string) string {
	if req.File != "" {
		return req.File
	}
	name := filepath.Base(localPath)
	if req.Subdirectory == "" {
		return name
	}
	dir := req.Subdirectory
	if !strings.HasSuffix(dir, "/") {
		dir += "/"
	}
	return dir + name
}

func uploadVolumeFiles(ctx context.Context, outcome *volumeTransferOutcome, jobID string) ([][]driver.Value, error) {
	req := &outcome.Request
	urls := outcome.Ticket.PresignedUrls
	if len(urls) < len(req.LocalPaths) {
		return nil, fmt.Errorf("PUT job %s returned %d presigned URLs for %d local files", jobID, len(urls), len(req.LocalPaths))
	}
	rows := make([][]driver.Value, len(req.LocalPaths))
	errs := runVolumeTransfers(ctx, len(req.LocalPaths), maxVolumeTransferConcurrency, func(i int) error {
		return uploadFileViaPresignedURLContext(ctx, urls[i], req.LocalPaths[i])
	})
	var failures []volumeFileFailure
	for i, local := range req.LocalPaths {
		target := volumePutTarget(req, local)
		if i < len(outcome.Ticket.Paths) && outcome.Ticket.Paths[i] != "" {
			target = outcome.Ticket.Paths[i]
		}
		var size int64
		if fi, err := os.Stat(local); err == nil {
			size = fi.Size()
		}
		status := volumeTransferSucceed
		if errs[i] != nil {
			status = volumeTransferFailed
			failures = append(failures, volumeFileFailure{source: local, target: target, jobID: jobID, err: redactURLError(errs[i], urls[i])})
		}
		rows[i] = []driver.Value{local, target, size, size, status}
	}
	if len(failures) > 0 {
		return nil, volumeFailuresError(volumeCommandPut, failures, len(req.LocalPaths))
	}
	return rows, nil
}

// buildVolumePutSQL expands the directory paths of a CONTINUE outcome and
// writes the PUT that lists the files, encoding literals under mode.
func buildVolumePutSQL(req *volumeTransferRequest, mode sqlEscapeMode) (string, error) {
	if req.VolumeIdentifier == "" {
		return "", errors.New("file transfer outcome has no volume identifier")
	}
	prefix := ""
	for _, opt := range req.Options {
		if strings.EqualFold(opt.Name, "SOURCE_PREFIX") {
			prefix = unquotePrefixValue(opt.Value)
			break
		}
	}
	files, err := expandLocalPaths(req.LocalPaths, prefix)
	if err != nil {
		return "", err
	}
	if len(files) == 0 {
		return "", errors.New("no local file to put")
	}
	var b strings.Builder
	b.WriteString("PUT ")
	for i, f := range files {
		lit, err := encodeSQLStringLiteral(f, mode)
		if err != nil {
			return "", fmt.Errorf("local path %q: %w", f, err)
		}
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(lit)
	}
	b.WriteString(" TO ")
	b.WriteString(req.VolumeIdentifier)
	if req.Subdirectory != "" {
		lit, err := encodeSQLStringLiteral(req.Subdirectory, mode)
		if err != nil {
			return "", fmt.Errorf("subdirectory: %w", err)
		}
		b.WriteString(" SUBDIRECTORY ")
		b.WriteString(lit)
	} else if req.File != "" {
		lit, err := encodeSQLStringLiteral(req.File, mode)
		if err != nil {
			return "", fmt.Errorf("file: %w", err)
		}
		b.WriteString(" FILE ")
		b.WriteString(lit)
	}
	for _, opt := range req.Options {
		value := opt.Value
		// The outcome carries SOURCE_PREFIX without its quotes, and a local
		// path written bare is a syntax error, so quote it again.
		if strings.EqualFold(opt.Name, "SOURCE_PREFIX") {
			lit, err := encodeSQLStringLiteral(unquotePrefixValue(value), mode)
			if err != nil {
				return "", fmt.Errorf("SOURCE_PREFIX: %w", err)
			}
			value = lit
		}
		b.WriteString(" ")
		b.WriteString(opt.Name)
		b.WriteString(" = ")
		b.WriteString(value)
	}
	return b.String(), nil
}

// expandLocalPaths replaces each path ending in / or * with the regular files
// below it whose paths start with prefix. The server requires every listed
// path to start with SOURCE_PREFIX and strips it to name the volume file, so
// the prefix is matched against the whole path, not the file name as JDBC
// does. Symbolic links to directories are not followed; links to regular
// files are included.
func expandLocalPaths(localPaths []string, prefix string) ([]string, error) {
	var files []string
	for _, p := range localPaths {
		if !strings.HasSuffix(p, "/") && !strings.HasSuffix(p, "*") {
			files = append(files, p)
			continue
		}
		// Keep a trailing / on the root so a root that is itself a link to a
		// directory is resolved.
		root := strings.TrimSuffix(p, "*")
		if root == "" {
			root = "."
		}
		err := filepath.WalkDir(root, func(walked string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.Type()&fs.ModeSymlink != 0 {
				fi, statErr := os.Stat(walked)
				if statErr != nil || !fi.Mode().IsRegular() {
					return nil
				}
			} else if !d.Type().IsRegular() {
				return nil
			}
			if strings.HasPrefix(walked, prefix) {
				files = append(files, walked)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("list local files under %q: %w", p, err)
		}
	}
	return files, nil
}

func runVolumeGet(ctx context.Context, exec volumeExecFunc, query string, args []driver.NamedValue, outcome *volumeTransferOutcome, jobID string) ([][]driver.Value, error) {
	var rows [][]driver.Value
	var failures []volumeFileFailure
	total := 0
	prevMarker := ""
	for round := 1; ; round++ {
		if outcome.Request.Command != volumeCommandGet {
			return nil, fmt.Errorf("GET job %s returned file transfer command %q", jobID, outcome.Request.Command)
		}
		if outcome.Status == volumeStatusFailed {
			return nil, fmt.Errorf("GET job %s failed: %s", jobID, outcome.Error)
		}
		pageRows, pageFailures, err := downloadVolumeFiles(ctx, outcome, jobID)
		if err != nil {
			return nil, err
		}
		rows = append(rows, pageRows...)
		failures = append(failures, pageFailures...)
		total += len(pageRows)

		if outcome.Status != volumeStatusContinue || outcome.NextMarker == "" {
			break
		}
		marker := outcome.NextMarker
		if marker == prevMarker {
			return nil, fmt.Errorf("GET job %s returned the same next marker twice", jobID)
		}
		if round >= maxVolumeTransferRounds {
			return nil, fmt.Errorf("GET did not finish within %d pages, last job %s", maxVolumeTransferRounds, jobID)
		}
		prevMarker = marker
		pageCtx := WithDriverFlags(ctx, DriverFlags{volumeNextMarkerFlag: marker})
		outcomeJSON, nextJobID, err := exec(pageCtx, query, args)
		if err != nil {
			return nil, err
		}
		jobID = nextJobID
		outcome, err = parseVolumeTransferOutcome(outcomeJSON)
		if err != nil {
			return nil, fmt.Errorf("GET job %s: %w", jobID, err)
		}
	}
	if len(failures) > 0 {
		return nil, volumeFailuresError(volumeCommandGet, failures, total)
	}
	return rows, nil
}

// volumeGetFileName names the local file for the i-th presigned URL.
func volumeGetFileName(req *volumeTransferRequest, presignedURL string) (string, error) {
	var name string
	if req.File != "" {
		name = path.Base(req.File)
	} else {
		u, err := url.Parse(presignedURL)
		if err != nil {
			return "", fmt.Errorf("parse presigned URL %s: %w", redactURL(presignedURL), err)
		}
		name = u.Path[strings.LastIndex(u.Path, "/")+1:]
	}
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') || strings.ContainsRune(name, filepath.Separator) {
		return "", fmt.Errorf("invalid volume file name %q", name)
	}
	return name, nil
}

func downloadVolumeFiles(ctx context.Context, outcome *volumeTransferOutcome, jobID string) ([][]driver.Value, []volumeFileFailure, error) {
	req := &outcome.Request
	urls := outcome.Ticket.PresignedUrls
	if len(req.LocalPaths) == 0 {
		return nil, nil, fmt.Errorf("GET job %s returned no local path", jobID)
	}
	if len(urls) == 0 {
		return nil, nil, nil
	}
	local := req.LocalPaths[0]
	toDir := false
	if fi, err := os.Stat(local); err == nil && fi.IsDir() {
		toDir = true
	} else if strings.HasSuffix(local, "/") || strings.HasSuffix(local, string(filepath.Separator)) {
		if err := os.MkdirAll(local, 0o755); err != nil {
			return nil, nil, fmt.Errorf("GET job %s: create local directory: %w", jobID, err)
		}
		toDir = true
	}

	names := make([]string, len(urls))
	targets := make([]string, len(urls))
	seen := make(map[string]bool, len(urls))
	duplicate := false
	for i, u := range urls {
		name, err := volumeGetFileName(req, u)
		if err != nil {
			return nil, nil, fmt.Errorf("GET job %s: %w", jobID, err)
		}
		target := local
		if toDir {
			target = filepath.Join(local, name)
		}
		if abs, err := filepath.Abs(target); err == nil {
			target = abs
		}
		names[i] = name
		targets[i] = target
		if seen[target] {
			duplicate = true
		}
		seen[target] = true
	}

	// Several URLs write the same file when the target is not a directory or
	// when two volume files share a name, so run those one at a time: the
	// later download replaces the earlier one, as in JDBC, instead of two
	// writers interleaving in one file.
	limit := maxVolumeTransferConcurrency
	if !toDir || duplicate {
		limit = 1
	}
	errs := runVolumeTransfers(ctx, len(urls), limit, func(i int) error {
		return downloadFileViaPresignedURL(ctx, urls[i], targets[i])
	})
	rows := make([][]driver.Value, len(urls))
	var failures []volumeFileFailure
	for i := range urls {
		var size int64
		status := volumeTransferSucceed
		if errs[i] != nil {
			status = volumeTransferFailed
			failures = append(failures, volumeFileFailure{source: names[i], target: targets[i], jobID: jobID, err: redactURLError(errs[i], urls[i])})
		} else if fi, err := os.Stat(targets[i]); err == nil {
			size = fi.Size()
		}
		rows[i] = []driver.Value{names[i], targets[i], size, size, status}
	}
	return rows, failures, nil
}

// runVolumeTransfers calls fn for 0..n-1 with at most limit calls in flight
// and returns the error of each call. Calls not started before ctx is done
// report ctx.Err().
func runVolumeTransfers(ctx context.Context, n, limit int, fn func(i int) error) []error {
	errs := make([]error, n)
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		select {
		case <-ctx.Done():
			errs[i] = ctx.Err()
			continue
		case sem <- struct{}{}:
		}
		if err := ctx.Err(); err != nil {
			<-sem
			errs[i] = err
			continue
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			errs[i] = fn(i)
		}(i)
	}
	wg.Wait()
	return errs
}

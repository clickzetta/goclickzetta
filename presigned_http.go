package goclickzetta

// Presigned URL transfers shared by BulkLoad and the PUT and GET statements.
// Files go straight to object storage over plain HTTP; no object storage SDK
// is involved.

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"
)

func uploadFileViaPresignedURL(presignedURL string, localFilePath string) error {
	return uploadFileViaPresignedURLContext(context.Background(), presignedURL, localFilePath)
}

// uploadFileViaPresignedURLContext is uploadFileViaPresignedURL with the
// request bound to ctx, so a cancelled caller stops the transfer.
func uploadFileViaPresignedURLContext(ctx context.Context, presignedURL string, localFilePath string) error {
	file, err := os.Open(localFilePath)
	if err != nil {
		return err
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		return err
	}

	req, err := newPresignedUploadRequest(ctx, presignedURL, file, stat.Size())
	if err != nil {
		return err
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return uploadHTTPError(req.URL, resp)
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}

// newPresignedUploadRequest builds the HTTP PUT of size bytes from body to
// presignedURL.
func newPresignedUploadRequest(ctx context.Context, presignedURL string, body io.Reader, size int64) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, "PUT", presignedURL, body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = size
	if strings.HasSuffix(strings.ToLower(req.URL.Hostname()), azureBlobHostSuffix) {
		// Put Blob on Azure rejects a request without the blob type, as the
		// Java driver also handles.
		req.Header.Set("x-ms-blob-type", "BlockBlob")
	}
	return req, nil
}

const (
	azureBlobHostSuffix = ".blob.core.windows.net"
	// maxUploadErrorBodyBytes bounds how much of a failed upload's response
	// body is read for the error summary.
	maxUploadErrorBodyBytes = 8192
	// maxUploadErrorFieldLength bounds each field copied into the error.
	maxUploadErrorFieldLength = 1024
)

// uploadHTTPError describes a failed upload as the Java driver does: the
// endpoint without its query (the signature), the request id headers of
// OSS, S3 and Azure, and the code, message and request id from a JSON or XML
// error body. No other part of the body is included.
func uploadHTTPError(u *url.URL, resp *http.Response) error {
	endpoint := url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path, RawPath: u.RawPath}
	var b strings.Builder
	fmt.Fprintf(&b, "upload to %s returned HTTP %d", endpoint.String(), resp.StatusCode)
	for _, h := range []string{"x-oss-request-id", "x-amz-request-id", "x-ms-request-id"} {
		if v := resp.Header.Get(h); v != "" {
			fmt.Fprintf(&b, " %s=%s", h, v)
		}
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxUploadErrorBodyBytes))
	io.Copy(io.Discard, resp.Body)
	for _, f := range uploadErrorFields(body) {
		v := f[1]
		if utf8.RuneCountInString(v) > maxUploadErrorFieldLength {
			v = string([]rune(v)[:maxUploadErrorFieldLength])
		}
		if u.RawQuery != "" {
			v = strings.ReplaceAll(v, u.RawQuery, "")
		}
		fmt.Fprintf(&b, " %s=%s", f[0], v)
	}
	return errors.New(b.String())
}

// uploadErrorFields returns the code, message and request id of an object
// storage error body, in the order found. A body that is neither JSON nor XML,
// or does not parse, yields nothing.
func uploadErrorFields(body []byte) [][2]string {
	body = bytes.TrimSpace(body)
	var fields [][2]string
	switch {
	case bytes.HasPrefix(body, []byte("{")):
		var root map[string]json.RawMessage
		if json.Unmarshal(body, &root) != nil {
			return nil
		}
		if inner, ok := root["error"]; ok {
			var m map[string]json.RawMessage
			if json.Unmarshal(inner, &m) == nil {
				root = m
			}
		}
		for _, name := range []string{"code", "Code", "message", "Message", "requestId", "RequestId"} {
			raw, ok := root[name]
			if !ok {
				continue
			}
			var v interface{}
			if json.Unmarshal(raw, &v) != nil {
				continue
			}
			switch v.(type) {
			case string, float64, bool:
				fields = append(fields, [2]string{name, fmt.Sprint(v)})
			}
		}
	case bytes.HasPrefix(body, []byte("<")):
		want := map[string]bool{"Code": true, "Message": true, "RequestId": true}
		found := map[string]string{}
		dec := xml.NewDecoder(bytes.NewReader(body))
		for {
			tok, err := dec.Token()
			if err != nil {
				break
			}
			se, ok := tok.(xml.StartElement)
			if !ok || !want[se.Name.Local] {
				continue
			}
			if _, seen := found[se.Name.Local]; seen {
				continue
			}
			var text string
			if dec.DecodeElement(&text, &se) == nil {
				found[se.Name.Local] = text
			}
		}
		for _, name := range []string{"Code", "Message", "RequestId"} {
			if v, ok := found[name]; ok {
				fields = append(fields, [2]string{name, v})
			}
		}
	}
	return fields
}

// downloadFileViaPresignedURL writes the object at presignedURL to localPath
// and removes the file again if the download does not complete.
func downloadFileViaPresignedURL(ctx context.Context, presignedURL string, localPath string) error {
	req, err := http.NewRequestWithContext(ctx, "GET", presignedURL, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("download returned HTTP %d", resp.StatusCode)
	}
	file, err := os.Create(localPath)
	if err != nil {
		return err
	}
	if _, err := io.Copy(file, resp.Body); err != nil {
		file.Close()
		os.Remove(localPath)
		return err
	}
	if err := file.Close(); err != nil {
		os.Remove(localPath)
		return err
	}
	return nil
}

// redactURL drops the query, fragment and user info of a presigned URL so the
// signature does not reach errors or logs.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		if i := strings.IndexAny(raw, "?#"); i >= 0 {
			return raw[:i]
		}
		return raw
	}
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	u.User = nil
	return u.String()
}

// redactURLError rewrites err so its text does not contain the query part of
// presignedURL.
func redactURLError(err error, presignedURL string) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = fmt.Errorf("%s %s: %v", ue.Op, strconv.Quote(redactURL(ue.URL)), ue.Err)
	}
	msg := err.Error()
	if presignedURL != "" && strings.Contains(msg, presignedURL) {
		return errors.New(strings.ReplaceAll(msg, presignedURL, redactURL(presignedURL)))
	}
	return err
}

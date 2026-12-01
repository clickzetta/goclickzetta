package goclickzetta

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNewPresignedUploadRequestAzureBlobType(t *testing.T) {
	cases := []struct {
		url  string
		want string
	}{
		{"https://acct.blob.core.windows.net/c/a.csv?sig=x", "BlockBlob"},
		{"https://ACCT.BLOB.CORE.WINDOWS.NET:443/c/a.csv?sig=x", "BlockBlob"},
		{"http://bucket.oss-cn-hangzhou.aliyuncs.com/a.csv?Signature=x", ""},
		{"https://bucket.s3.amazonaws.com/a.csv?X-Amz-Signature=x", ""},
		{"https://blob.core.windows.net.example.com/a.csv", ""},
	}
	for _, tc := range cases {
		req, err := newPresignedUploadRequest(context.Background(), tc.url, strings.NewReader("abc"), 3)
		if err != nil {
			t.Fatalf("%s: %v", tc.url, err)
		}
		if got := req.Header.Get("x-ms-blob-type"); got != tc.want {
			t.Errorf("%s: x-ms-blob-type = %q, want %q", tc.url, got, tc.want)
		}
		if req.Method != http.MethodPut || req.ContentLength != 3 {
			t.Errorf("%s: method %s, length %d", tc.url, req.Method, req.ContentLength)
		}
	}
}

func uploadErrorFor(t *testing.T, contentType, body string, headers map[string]string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	local := filepath.Join(t.TempDir(), "a.csv")
	if err := os.WriteFile(local, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := uploadFileViaPresignedURL(srv.URL+"/bucket/a.csv?Signature=SECRETSIG&Expires=1", local)
	if err == nil {
		t.Fatal("expected an error")
	}
	return err.Error()
}

func TestUploadErrorSummaryXML(t *testing.T) {
	body := `<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>SignatureDoesNotMatch</Code>
  <Message>The request signature we calculated does not match the signature you provided.</Message>
  <RequestId>REQ-1</RequestId>
  <StringToSign>PUT\n\n\n1\n/bucket/a.csv</StringToSign>
  <OSSAccessKeyId>AKID-SECRET</OSSAccessKeyId>
</Error>`
	msg := uploadErrorFor(t, "application/xml", body, map[string]string{"x-oss-request-id": "HDR-1"})
	for _, want := range []string{
		"/bucket/a.csv returned HTTP 403",
		"x-oss-request-id=HDR-1",
		"Code=SignatureDoesNotMatch",
		"Message=The request signature we calculated",
		"RequestId=REQ-1",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q does not contain %q", msg, want)
		}
	}
	for _, leak := range []string{"SECRETSIG", "Signature=", "StringToSign", "AKID-SECRET"} {
		if strings.Contains(msg, leak) {
			t.Errorf("error %q leaks %q", msg, leak)
		}
	}
}

func TestUploadErrorSummaryJSON(t *testing.T) {
	body := `{"error":{"code":"AuthorizationFailure","message":"no access","requestId":"REQ-2","detail":"SECRET"}}`
	msg := uploadErrorFor(t, "application/json", body, map[string]string{"x-ms-request-id": "HDR-2"})
	for _, want := range []string{"x-ms-request-id=HDR-2", "code=AuthorizationFailure", "message=no access", "requestId=REQ-2"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q does not contain %q", msg, want)
		}
	}
	if strings.Contains(msg, "SECRET") {
		t.Errorf("error %q leaks the signature or unlisted fields", msg)
	}
}

func TestUploadErrorSummaryPlainBody(t *testing.T) {
	msg := uploadErrorFor(t, "text/plain", "forbidden SECRETSIG", nil)
	if !strings.Contains(msg, "returned HTTP 403") || strings.Contains(msg, "SECRETSIG") || strings.Contains(msg, "forbidden") {
		t.Errorf("error = %q", msg)
	}
}

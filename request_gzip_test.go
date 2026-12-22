package goclickzetta

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/clickzetta/goclickzetta/protos/bulkload/ingestion"
	"github.com/valyala/fastjson"
)

func TestGatewayRequestGzip(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dsnParam string
		encoding string
	}{
		{name: "unset"},
		{name: "disabled", dsnParam: "&gzip_request=false"},
		{name: "enabled", dsnParam: "&gzip_request=true", encoding: "gzip"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type request struct {
				path     string
				encoding string
				body     []byte
			}
			var mu sync.Mutex
			var requests []request
			submits := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read %s body: %v", r.URL.Path, err)
					http.Error(w, "read failed", http.StatusBadRequest)
					return
				}
				if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" || r.ContentLength != int64(len(body)) {
					t.Errorf("%s received method=%s, Content-Type=%q, Content-Length=%d, body length=%d",
						r.URL.Path, r.Method, r.Header.Get("Content-Type"), r.ContentLength, len(body))
				}
				mu.Lock()
				defer mu.Unlock()
				requests = append(requests, request{r.URL.Path, r.Header.Get("Content-Encoding"), body})
				switch requestPath(r.URL.Path) {
				case GetTokenPath:
					io.WriteString(w, `{"data":{"token":"t1"}}`)
				case SubmitJobRequestPath:
					submits++
					if tc.encoding == "gzip" && submits == 1 {
						io.WriteString(w, `{"status":{"errorCode":"CZLH-60023"}}`)
						return
					}
					io.WriteString(w, `{"status":{"state":"RUNNING"}}`)
				case GetJobResultPath, CancelJobPath:
					io.WriteString(w, `{"status":{"state":"SUCCEED"}}`)
				case GETWAYPATH:
					io.WriteString(w, `{"status":{"code":"SUCCESS"},"message":"{}"}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			dsn := "u:p@http(" + strings.TrimPrefix(server.URL, "http://") + ")/public?virtualCluster=vc&workspace=ws&instance=i&separate_params=true&arrow_batch_size=2"
			conn, err := connect(dsn + tc.dsnParam)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			rows := [][]interface{}{{int64(0)}, {int64(1)}, {int64(2)}}
			bindings := []driver.NamedValue{{Ordinal: 1, Value: rows}}
			const insert = "INSERT INTO target (id) USING ARROW"
			if _, err := conn.ExecContext(context.Background(), insert, bindings); err != nil {
				t.Fatalf("submit SQL: %v", err)
			}
			if _, err := conn.GateWayCall(&ingestion.CreateBulkLoadStreamRequest{PartitionSpec: "ds=20261222"}, ingestion.MethodEnum_CREATE_BULK_LOAD_STREAM_V2); err != nil {
				t.Fatalf("call gateway: %v", err)
			}
			if err := conn.cancelJob(jobId{ID: "test-job"}, map[string]string{"Content-Type": "application/json"}); err != nil {
				t.Fatalf("cancel job: %v", err)
			}

			wantPaths := []requestPath{GetTokenPath, SubmitJobRequestPath, GetJobResultPath, GETWAYPATH, CancelJobPath}
			if tc.encoding == "gzip" {
				wantPaths = append([]requestPath{GetTokenPath, SubmitJobRequestPath}, wantPaths[1:]...)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(requests) != len(wantPaths) {
				t.Fatalf("got %d requests, want %d", len(requests), len(wantPaths))
			}
			if tc.encoding == "gzip" && !bytes.Equal(requests[1].body, requests[2].body) {
				t.Fatal("submit retry sent a different compressed body")
			}
			for i, path := range wantPaths {
				got := requests[i]
				wantEncoding := ""
				if path == SubmitJobRequestPath || path == GETWAYPATH {
					wantEncoding = tc.encoding
				}
				if got.path != string(path) || got.encoding != wantEncoding {
					t.Fatalf("request %d = %s with Content-Encoding %q, want %s with %q", i, got.path, got.encoding, path, wantEncoding)
				}
				body := got.body
				if wantEncoding == "gzip" {
					reader, err := gzip.NewReader(bytes.NewReader(body))
					if err != nil {
						t.Fatalf("open %s gzip body: %v", path, err)
					}
					body, err = io.ReadAll(reader)
					reader.Close()
					if err != nil {
						t.Fatalf("decompress %s body: %v", path, err)
					}
				}
				parsed, err := fastjson.ParseBytes(body)
				if err != nil {
					t.Fatalf("parse %s body: %v", path, err)
				}
				switch path {
				case SubmitJobRequestPath:
					job := parsed.Get("jobDesc", "sqlJob")
					queries := job.GetArray("query")
					if len(queries) != 1 || !strings.HasPrefix(string(queries[0].GetStringBytes()), insert) {
						t.Fatalf("unexpected submit request: %s", body)
					}
					inputs := job.GetArray("binaryValues", "inputs")
					if len(inputs) != 2 {
						t.Fatalf("got %d Arrow batches, want 2", len(inputs))
					}
					for batch, input := range inputs {
						payload, err := base64.StdEncoding.DecodeString(string(input.GetStringBytes()))
						if err != nil {
							t.Fatal(err)
						}
						checkArrowBindingBatch(t, payload, int64(batch*2), int64(2-batch))
					}
				case GETWAYPATH:
					message, err := fastjson.ParseBytes(parsed.GetStringBytes("message"))
					if err != nil {
						t.Fatalf("parse gateway message: %v", err)
					}
					if string(message.GetStringBytes("partition_spec")) != "ds=20261222" {
						t.Fatalf("unexpected gateway request: %s", body)
					}
				}
			}
		})
	}
}

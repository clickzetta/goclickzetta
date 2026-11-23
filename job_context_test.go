package goclickzetta

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"
)

// contextJobClient models a server that has accepted the job but is still
// holding either the submit or a poll when the caller stops waiting.
type contextJobClient struct {
	recordingMockClient
	waitPath          requestPath
	waitBody          bool
	responseBody      *contextJobBody
	stop              context.CancelFunc
	cancelErr         error
	cancelContextErr  error
	cancelHasDeadline bool
	cancelTimeLeft    time.Duration
}

func (m *contextJobClient) Post(ctx context.Context, u *url.URL, headers map[string]string, body []byte, timeout time.Duration) (*http.Response, error) {
	res, err := m.recordingMockClient.Post(ctx, u, headers, body, timeout)
	if err != nil {
		return nil, err
	}
	if u.Path == string(CancelJobPath) {
		m.cancelContextErr = ctx.Err()
		deadline, ok := ctx.Deadline()
		m.cancelHasDeadline = ok
		m.cancelTimeLeft = time.Until(deadline)
		if m.cancelErr != nil {
			res.Body.Close()
			return nil, m.cancelErr
		}
	} else if u.Path == string(m.waitPath) {
		if m.waitBody {
			res.Body.Close()
			m.responseBody = &contextJobBody{ctx: ctx, stop: m.stop}
			res.Body = m.responseBody
			return res, nil
		}
		if m.stop != nil {
			m.stop()
		}
		<-ctx.Done()
		res.Body.Close()
		// A transport can report an error other than ctx.Err(). The SDK
		// must still return the caller's original context error.
		return nil, errors.New("request interrupted")
	}
	return res, nil
}

type contextJobBody struct {
	ctx    context.Context
	stop   context.CancelFunc
	closed bool
}

func (b *contextJobBody) Read([]byte) (int, error) {
	if b.stop != nil {
		b.stop()
	}
	<-b.ctx.Done()
	return 0, errors.New("response interrupted")
}

func (b *contextJobBody) Close() error {
	b.closed = true
	return nil
}

func TestExecInternal_CallerContextCancelsJob(t *testing.T) {
	for _, phase := range []struct {
		name string
		path requestPath
		body bool
	}{
		{"submit", SubmitJobRequestPath, false},
		{"poll", GetJobResultPath, false},
		{"submit_body", SubmitJobRequestPath, true},
		{"poll_body", GetJobResultPath, true},
	} {
		for _, deadline := range []bool{false, true} {
			for _, cancelFails := range []bool{false, true} {
				name := phase.name + "/cancel"
				if deadline {
					name = phase.name + "/deadline"
				}
				if cancelFails {
					name += "/cancel_request_fails"
				}
				t.Run(name, func(t *testing.T) {
					ctx, stop := context.WithCancel(context.Background())
					wantErr := context.Canceled
					wantAgent := cancelUserAgentByUser
					if deadline {
						stop()
						ctx, stop = context.WithTimeout(context.Background(), 150*time.Millisecond)
						wantErr = context.DeadlineExceeded
						wantAgent = cancelUserAgentByTimeout
					}
					defer stop()
					mock := &contextJobClient{waitPath: phase.path, waitBody: phase.body}
					mock.body = []byte(`{"status":{"state":"RUNNING"}}`)
					if !deadline {
						mock.stop = stop
					}
					if cancelFails {
						mock.cancelErr = errors.New("cancel unavailable")
					}
					conn := newTestConnWithRetries(mock, 3)
					// A connection context can also be over. Cleanup must
					// use neither it nor the canceled caller context.
					connectionCtx, stopConn := context.WithCancel(context.Background())
					conn.ctx = connectionCtx
					stopConn()
					ctx = WithDriverFlags(ctx, map[string]string{"workspace": "query-workspace"})

					result, err := conn.execInternal(ctx, "sdk.job.timeout=60;select 1", nil)
					if !errors.Is(err, wantErr) {
						t.Errorf("error = %v, want %v", err, wantErr)
					}
					if result == nil || result.Success || result.Message != wantErr.Error() {
						t.Errorf("response = %+v, want the context failure", result)
					}
					if phase.body && (mock.responseBody == nil || !mock.responseBody.closed) {
						t.Error("interrupted response body was not closed")
					}
					submits := mock.requestsTo("submitJob")
					if len(submits) != 1 {
						t.Fatalf("submit attempts = %d, want 1", len(submits))
					}
					wantPolls := 0
					if phase.path == GetJobResultPath {
						wantPolls = 1
					}
					if got := len(mock.requestsTo("getJob")); got != wantPolls {
						t.Errorf("poll attempts = %d, want %d", got, wantPolls)
					}
					cancelReq := onlyCancelRequest(t, &mock.recordingMockClient)
					submitReq := parseRequest(t, submits[0].body)
					jobID := string(submitReq.GetStringBytes("jobDesc", "jobId", "id"))
					if got := string(cancelReq.GetStringBytes("job_id", "id")); jobID == "" || got != jobID {
						t.Errorf("cancel job ID = %q, submitted %q", got, jobID)
					}
					if got := string(cancelReq.GetStringBytes("job_id", "workspace")); got != "query-workspace" {
						t.Errorf("cancel workspace = %q, want query-workspace", got)
					}
					if got := string(cancelReq.GetStringBytes("user_agent")); got != wantAgent {
						t.Errorf("cancel user agent = %q, want %q", got, wantAgent)
					}
					if mock.cancelContextErr != nil || !mock.cancelHasDeadline || mock.cancelTimeLeft <= 0 || mock.cancelTimeLeft > 5*time.Second {
						t.Errorf("cancel context: error=%v, deadline=%v, remaining=%v; want a live context bounded by 5s", mock.cancelContextErr, mock.cancelHasDeadline, mock.cancelTimeLeft)
					}
					if err := conn.Cancel(""); err == nil {
						t.Error("job still registered on the connection after returning")
					}
				})
			}
		}
	}
}

func TestExecInternal_CallerContextDuringBackoff(t *testing.T) {
	for _, phase := range []struct {
		name string
		path requestPath
	}{
		{"submit", SubmitJobRequestPath},
		{"poll", GetJobResultPath},
	} {
		t.Run(phase.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 120*time.Millisecond)
			defer stop()
			mock := &recordingMockClient{body: []byte(`{"status":{"state":"RUNNING"}}`)}
			mock.errFor = func(path string) error {
				if path == string(phase.path) {
					if ctx.Err() != nil {
						t.Error("retried a request after the caller context ended")
					}
					return errors.New("temporary network failure")
				}
				return nil
			}
			retries := 3
			if phase.path == SubmitJobRequestPath {
				// Also cover cancellation during the final submit backoff.
				retries = 1
			}
			conn := newTestConnWithRetries(mock, retries)
			_, err := conn.execInternal(ctx, "select 1", nil)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("error = %v, want context.DeadlineExceeded", err)
			}
			onlyCancelRequest(t, mock)
		})
	}
}

func TestExecInternal_CallerContextAlreadyCanceled(t *testing.T) {
	mock := &recordingMockClient{}
	conn := newTestConnWithRetries(mock, 3)
	ctx, stop := context.WithCancel(context.Background())
	stop()
	_, err := conn.execInternal(ctx, "select 1", nil)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", err)
	}
	if got := mock.requestCount(); got != 0 {
		t.Errorf("requests = %d, want 0 for a job never submitted", got)
	}
}

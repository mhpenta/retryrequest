package retryrequest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/cenkalti/backoff/v7"
)

func TestOnRetryReportsScheduledAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		networkErr := errors.New("connection reset")
		var events []RetryEvent
		var logs bytes.Buffer
		calls := 0
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			time.Sleep(time.Second)
			switch calls {
			case 1:
				return &http.Response{
					StatusCode: 503, Header: http.Header{"Retry-After": {"4"}},
					Body: io.NopCloser(strings.NewReader("unavailable")),
				}, nil
			case 2:
				// A wrapped backoff error must not override the HTTP policy.
				return nil, backoff.RetryAfter(time.Hour, networkErr)
			case 3:
				return &http.Response{StatusCode: 200, Body: io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))}, nil
			default:
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
		})
		client := New(WithHTTPClient(&http.Client{Transport: transport}), fixedBackOff(2*time.Second),
			WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
			WithOnRetry(func(event RetryEvent) {
				events = append(events, event)
			}))
		got, err := client.GetBytes(t.Context(), "https://example.test:443/private")
		if err != nil || string(got) != "ok" || calls != 4 || len(events) != 3 {
			t.Fatalf("body = %q, error = %v, calls = %d, events = %+v", got, err, calls, events)
		}
		for i, want := range []struct {
			status         int
			elapsed, delay time.Duration
		}{
			{503, time.Second, 4 * time.Second},
			{0, 6 * time.Second, 2 * time.Second},
			{200, 9 * time.Second, 2 * time.Second},
		} {
			event := events[i]
			if event.Attempt != i+1 || event.Host != "example.test" || event.StatusCode != want.status ||
				event.Elapsed != want.elapsed || event.Delay != want.delay {
				t.Errorf("event %d = %+v, want %+v", i+1, event, want)
			}
		}
		var status *StatusError
		if !errors.As(events[0].Err, &status) || string(status.Body) != "unavailable" ||
			!errors.Is(events[1].Err, networkErr) || !errors.Is(events[2].Err, io.ErrUnexpectedEOF) {
			t.Fatalf("missing failure in events: %+v", events)
		}
		if strings.Count(logs.String(), "Retrying HTTP request") != len(events) {
			t.Fatalf("logs = %q", logs.String())
		}
	})
}

func TestOnRetrySkipsUnscheduledAttempts(t *testing.T) {
	for _, tt := range []struct {
		name   string
		option Option
		reason RetryReason
	}{
		{"max attempts", WithMaxAttempts(1), RetryReasonMaxAttempts},
		{"elapsed budget", WithMaxElapsedTime(time.Second), RetryReasonMaxElapsedTime},
		{"wait cap", WithMaxRetryWait(time.Second), RetryReasonRetryAfterTooLong},
		{"deadline", fixedBackOff(time.Hour), RetryReasonContextDeadline},
		{"policy stop", fixedBackOff(backoff.Stop), RetryReasonBackOffStop},
		{"nonretryable", WithRetryIf(func(*http.Response, error) bool { return false }), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			calls := 0
			client := New(WithHTTPClient(statusClient(&calls, 503, "5")), fixedBackOff(0), tt.option,
				WithOnRetry(func(event RetryEvent) { t.Fatalf("unexpected retry: %+v", event) }))
			_, err := client.GetBytes(ctx, "https://example.test")
			var status *StatusError
			var retry *RetryError
			if !errors.As(err, &status) || calls != 1 || errors.As(err, &retry) != (tt.reason != "") ||
				(retry != nil && retry.Reason != tt.reason) {
				t.Fatalf("error = %#v, calls = %d, want reason %q", err, calls, tt.reason)
			}
		})
	}
}

func TestOnRetryCancellationPreservesFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls, events := 0, 0
	client := New(WithHTTPClient(failingClient(&calls)), fixedBackOff(0),
		WithOnRetry(func(event RetryEvent) {
			events++
			if event.Delay != 0 {
				t.Errorf("delay = %s, want immediate retry", event.Delay)
			}
			cancel()
		}))
	_, err := client.GetBytes(ctx, "https://example.test")
	var status *StatusError
	var retry *RetryError
	if calls != 1 || events != 1 || !errors.Is(err, context.Canceled) || !errors.As(err, &status) || errors.As(err, &retry) {
		t.Fatalf("calls = %d, events = %d, error = %v", calls, events, err)
	}
}

func TestBeforeAttemptSignsEachAttempt(t *testing.T) {
	const payload = `{"query":"filings"}`
	var (
		mu   sync.Mutex
		seen []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		mu.Lock()
		seen = append(seen, fmt.Sprintf("%s %v %s", req.Header.Get("Authorization"), req.Header.Values("X-Attempt"), body))
		n := len(seen)
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()

	client := New(fixedBackOff(0), WithRetryNonIdempotent(), WithBeforeAttempt(func(req *http.Request, attempt int) error {
		// Sign over the payload, read through GetBody so the attempt's body stays intact.
		body, err := req.GetBody()
		if err != nil {
			return err
		}
		defer body.Close()
		sum := sha256.New()
		if _, err := io.Copy(sum, body); err != nil {
			return err
		}
		req.Header.Set("Authorization", fmt.Sprintf("sig-%d-%s", attempt, hex.EncodeToString(sum.Sum(nil))[:8]))
		req.Header.Add("X-Attempt", fmt.Sprint(attempt))
		return nil
	}))
	got, err := client.PostBytes(t.Context(), server.URL, "application/json", []byte(payload))
	if err != nil || string(got) != "ok" {
		t.Fatalf("body = %q, error = %v", got, err)
	}
	digest := sha256.Sum256([]byte(payload))
	sig := hex.EncodeToString(digest[:])[:8]
	want := []string{
		fmt.Sprintf("sig-1-%s [1] %s", sig, payload),
		fmt.Sprintf("sig-2-%s [2] %s", sig, payload),
	}
	if fmt.Sprint(seen) != fmt.Sprint(want) {
		t.Fatalf("server saw %q, want %q", seen, want)
	}
}

func TestBeforeAttemptErrorStopsTheRequest(t *testing.T) {
	refresh := errors.New("token refresh failed")
	t.Run("on a retry", func(t *testing.T) {
		calls := 0
		_, err := New(WithHTTPClient(failingClient(&calls)), fixedBackOff(0), WithBeforeAttempt(func(_ *http.Request, attempt int) error {
			if attempt == 2 {
				return refresh
			}
			return nil
		})).GetBytes(t.Context(), "https://example.test")
		var status *StatusError
		if !errors.Is(err, refresh) || !errors.As(err, &status) || status.StatusCode != 503 || calls != 1 {
			t.Fatalf("error = %v, attempts sent = %d", err, calls)
		}
	})
	t.Run("before the first attempt", func(t *testing.T) {
		calls := 0
		body := &countedBody{Reader: strings.NewReader("payload")}
		req, err := http.NewRequest(http.MethodPut, "https://example.test", body)
		if err != nil {
			t.Fatal(err)
		}
		_, err = New(WithHTTPClient(failingClient(&calls)), WithBeforeAttempt(func(*http.Request, int) error { return refresh })).
			Do(t.Context(), req)
		if !errors.Is(err, refresh) || calls != 0 || !body.closed {
			t.Fatalf("error = %v, attempts sent = %d, body closed = %t", err, calls, body.closed)
		}
	})
}

func TestBeforeAttemptCannotReplayChangedWrite(t *testing.T) {
	for _, tt := range []struct {
		name   string
		method string
		change func(*http.Request)
	}{
		{"method", http.MethodGet, func(req *http.Request) { req.Method = http.MethodPost }},
		{"removed key", http.MethodPost, func(req *http.Request) { req.Header.Del("X-Operation-ID") }},
		{"replaced key", http.MethodPost, func(req *http.Request) { req.Header.Set("X-Operation-ID", "changed") }},
	} {
		for _, changeAt := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s on attempt %d", tt.name, changeAt), func(t *testing.T) {
				req, err := http.NewRequest(tt.method, "https://example.test", strings.NewReader("write"))
				if err != nil {
					t.Fatal(err)
				}
				calls := 0
				transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
					calls++
					req.Body.Close()
					return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
				})
				replay := &countedBody{Reader: strings.NewReader("write")}
				req.GetBody = func() (io.ReadCloser, error) { return replay, nil }
				client := New(WithHTTPClient(&http.Client{Transport: transport}), fixedBackOff(0),
					WithIdempotencyKeyHeader("X-Operation-ID"), WithBeforeAttempt(func(req *http.Request, attempt int) error {
						if attempt == changeAt {
							tt.change(req)
						}
						return nil
					}))
				_, err = client.Do(t.Context(), req)
				var status *StatusError
				if calls != 1 || !errors.As(err, &status) || status.StatusCode != 503 || replay.closed != (changeAt == 2) {
					t.Fatalf("error = %v, sends = %d, replay body closed = %t", err, calls, replay.closed)
				}
			})
		}
	}
}

func TestInvalidRequestsAreNotRetried(t *testing.T) {
	for _, tt := range []struct {
		name  string
		setup func(*http.Request)
	}{
		{"header value", func(r *http.Request) { r.Header["X-Note"] = []string{"line one\nline two"} }},
		{"header name", func(r *http.Request) { r.Header["Bad Name"] = []string{"value"} }},
		{"method", func(r *http.Request) { r.Method = "BAD METHOD" }},
		{"trailer", func(r *http.Request) { r.Trailer = http.Header{"Bad Name": {"value"}} }},
		{"no host", func(r *http.Request) { r.URL.Host = "" }},
		{"request URI", func(r *http.Request) { r.RequestURI = "/path" }},
		{"nil URL", func(r *http.Request) { r.URL = nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, "http://example.test", bytes.NewReader(nil))
			if err != nil {
				t.Fatal(err)
			}
			tt.setup(req)
			attempts := 0
			_, err = New(fixedBackOff(0), WithRetryNonIdempotent(), WithBeforeAttempt(func(*http.Request, int) error {
				attempts++
				return nil
			})).Do(t.Context(), req)
			var retryErr *RetryError
			if err == nil || errors.As(err, &retryErr) || attempts != 1 || !IsPermanentTransportError(err) {
				t.Fatalf("error = %v, attempts = %d", err, attempts)
			}
		})
	}
}

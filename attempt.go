package retryrequest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/cenkalti/backoff/v7"
)

// readFunc consumes a 2xx response within an attempt and always closes its body.
type readFunc func(*http.Response) ([]byte, error)

type attemptResult struct {
	resp    *http.Response
	payload []byte
}

func (r *retryCall) runAttempt() (attemptResult, error) {
	req, err := r.prepareAttempt()
	if err != nil {
		return attemptResult{}, backoff.Permanent(err)
	}
	resp, err := r.client.send(req)
	return r.processResponse(resp, err)
}

func (r *retryCall) prepareAttempt() (*http.Request, error) {
	ctx := r.request.Context()
	hasBody := r.request.Body != nil && r.request.Body != http.NoBody
	if ctx.Err() != nil {
		if r.attempts == 0 && hasBody {
			_ = r.request.Body.Close()
		}
		return nil, contextError(ctx, r.lastErr)
	}
	attempt := r.request.Clone(ctx)
	if r.fallback {
		attempt.Header.Del("User-Agent")
	}
	if r.attempts > 0 && hasBody {
		body, err := r.request.GetBody()
		if body == nil && err == nil {
			err = errors.New("GetBody returned a nil body")
		}
		if err != nil {
			if body != nil {
				_ = body.Close()
			}
			return nil, errors.Join(r.lastErr, fmt.Errorf("replay request body: %w", err))
		}
		attempt.Body = body
	}
	r.attempts++
	if hook := r.client.beforeAttempt; hook != nil {
		err := hook(attempt, r.attempts)
		if err == nil && !idempotentMethod(attempt.Method) {
			r.client.filterKeys(attempt.Header, attempt.Header)
		}
		if err == nil && r.replayable && !r.client.preservesReplay(r.request, attempt) {
			// A modified first request may be sent once. A retry must
			// still represent the original operation.
			r.replayable = false
			if r.attempts > 1 {
				err = errors.New("hook changed the request method or idempotency key")
			}
		}
		if err != nil {
			if attempt.Body != nil {
				_ = attempt.Body.Close()
			}
			return nil, errors.Join(r.lastErr, fmt.Errorf("before attempt %d: %w", r.attempts, err))
		}
	}
	return attempt, nil
}

// processResponse transfers an open successful response to Do or consumes
// it here so buffered helpers can retry an interrupted body.
func (r *retryCall) processResponse(resp *http.Response, err error) (attemptResult, error) {
	if errors.Is(err, errRateLimitWait) {
		// This round trip never started. Keep the failure that led to it.
		return r.finish(errors.Join(r.lastErr, err), false)
	}

	r.schedule.statusWait = statusWait{}
	r.statusCode = 0
	if resp != nil {
		r.statusCode = resp.StatusCode
	}
	ctx := r.request.Context()
	if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if r.read == nil {
			return attemptResult{resp: resp}, nil
		}
		payload, readErr := r.read(resp)
		if readErr == nil {
			return attemptResult{payload: payload}, nil
		}
		retry := ctx.Err() == nil && r.replayable && !permanentReadError(readErr) && r.client.retryIf(resp, readErr)
		return r.finish(readErr, retry)
	}

	// A status failure reaches the predicate with a nil transport error.
	// On a redirect error net/http has already closed any response body.
	failure := err
	if err == nil {
		status, drainErr := responseError(resp, r.host)
		if permanentReadError(drainErr) {
			return r.finish(errors.Join(status, drainErr), false)
		}
		failure = status
		r.schedule.statusWait = r.client.waitForStatus(status)
	}
	retry := ctx.Err() == nil && r.replayable && !terminalError(err) && r.client.retryIf(resp, err)
	if retry && r.client.fallbackUserAgent && err != nil && resp == nil {
		r.fallback = true
	}
	return r.finish(failure, retry)
}

func (r *retryCall) finish(failure error, retry bool) (attemptResult, error) {
	if ctx := r.request.Context(); ctx.Err() != nil {
		return attemptResult{}, backoff.Permanent(contextError(ctx, failure))
	}
	if !retry {
		return attemptResult{}, backoff.Permanent(failure)
	}
	// Keep the real failure outside backoff.Retry so a wrapped
	// backoff.RetryAfter cannot override the HTTP wait policy.
	r.lastErr = failure
	return attemptResult{}, errRetry
}

func idempotentMethod(method string) bool {
	switch method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete:
		return true
	}
	return false
}

func (c *Client) keyHeaders() [3]string {
	return [3]string{"Idempotency-Key", "X-Idempotency-Key", c.idempotencyHeader}
}

// prepareReplay resolves the key once on the request cloned for each attempt.
func (c *Client) prepareReplay(req *http.Request, callerHeaders http.Header) bool {
	if idempotentMethod(req.Method) {
		return true
	}
	hasKey := c.filterKeys(req.Header, callerHeaders)
	if !hasKey && c.idempotencyHeader != "" {
		req.Header.Set(c.idempotencyHeader, newIdempotencyKey())
		hasKey = true
	}
	return hasKey || c.retryNonIdempotent
}

// filterKeys keeps only keys with a nonblank value in source. The standard
// transport treats even an empty key as permission to replay a write.
func (c *Client) filterKeys(headers, source http.Header) bool {
	hasKey := false
	for _, header := range c.keyHeaders() {
		if header == "" {
			continue
		}
		if strings.TrimSpace(source.Get(header)) != "" {
			hasKey = true
		} else {
			headers.Del(header)
		}
	}
	return hasKey
}

func (c *Client) preservesReplay(original, attempt *http.Request) bool {
	if original.Method != attempt.Method {
		return false
	}
	if !idempotentMethod(original.Method) && !c.retryNonIdempotent {
		for _, header := range c.keyHeaders() {
			if header != "" && !slices.Equal(original.Header.Values(header), attempt.Header.Values(header)) {
				return false
			}
		}
	}
	return true
}

func newIdempotencyKey() string {
	// Generate a version 4 UUID.
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (c *Client) requestWithDefaults(ctx context.Context, req *http.Request) *http.Request {
	request := req.Clone(ctx)
	if request.Header == nil {
		request.Header = make(http.Header)
	}
	for key, values := range c.headers {
		if _, exists := request.Header[key]; !exists {
			request.Header[key] = values
		}
	}
	return request
}

func (c *Client) send(req *http.Request) (*http.Response, error) {
	if c.perAttemptTimeout <= 0 {
		return c.httpClient.Do(req)
	}
	ctx, cancel := context.WithTimeout(req.Context(), c.perAttemptTimeout)
	resp, err := c.httpClient.Do(req.WithContext(ctx))
	if err != nil {
		cancel()
		return resp, err
	}
	body := resp.Body
	resp.Body = &responseReader{Reader: body, close: func() error {
		defer cancel()
		return body.Close()
	}}
	return resp, nil
}

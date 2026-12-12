// Package retryrequest is an HTTP client that retries transient failures
// within bounds you set: an attempt limit, an elapsed-time budget, a cap on
// each wait, and the caller's context deadline.
//
// It retries transport errors, 408, 425, 429, and most 5xx responses with
// jittered exponential backoff, honoring Retry-After. Requests that are not
// idempotent, such as POST, get one attempt unless they carry an idempotency
// key or the client opts in. GetBytes and PostBytes read the body inside each
// attempt, so a truncated body is fetched again; GetReader and Do return the
// open response. Failures come back as *StatusError, *RetryError, or the
// underlying error, all usable with errors.Is and errors.As.
package retryrequest

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/cenkalti/backoff/v7"
	"golang.org/x/time/rate"
)

const maxDrainBytes = 64 << 10

// defaultHTTPClient has no overall Timeout, which would also cut off long
// response bodies. ResponseHeaderTimeout catches a server that never answers;
// the caller's context and WithPerAttemptTimeout bound the rest.
var defaultHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: time.Second,
	},
}

// Client makes HTTP requests with retries. Construct it with New. A Client can
// be shared by concurrent callers.
type Client struct {
	httpClient         *http.Client
	limiter            *rate.Limiter
	newBackOff         func() backoff.BackOff
	maxAttempts        uint
	maxElapsed         time.Duration
	maxWait            time.Duration
	maxWaitSet         bool
	minWaitOn429       time.Duration
	waitOn503          time.Duration
	retryAfterAll      bool
	retryIf            func(*http.Response, error) bool
	headers            http.Header
	maxBodyBytes       int64
	perAttemptTimeout  time.Duration
	logger             *slog.Logger
	fallbackUserAgent  bool
	utf8Conversion     bool
	retryNonIdempotent bool
	idempotencyHeader  string
	beforeAttempt      func(*http.Request, int) error
	onRetry            func(RetryEvent)
}

// New constructs a client. Defaults are four attempts, a 30-second retry
// window, jittered exponential backoff with a 10-second maximum wait, and a
// 50 MiB limit on helper output.
func New(opts ...Option) *Client {
	c := &Client{
		httpClient:   defaultHTTPClient,
		maxAttempts:  4,
		maxElapsed:   30 * time.Second,
		maxWait:      10 * time.Second,
		retryIf:      DefaultRetryIf,
		headers:      make(http.Header),
		maxBodyBytes: 50 << 20,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.limiter != nil {
		c.httpClient = withRateLimitedTransport(c.httpClient, c.limiter)
	}
	if c.newBackOff == nil {
		c.newBackOff = c.defaultBackOff
		c.maxWaitSet = true // the default backoff is always capped
	}
	return c
}

// Do sends req using ctx in place of req's context. It returns open 2xx
// responses. The caller closes the body, which releases the per-attempt
// timeout. Failed responses are drained and closed here. Do leaves decoding
// and read limits to the caller or the injected transport.
//
// Like http.Client.Do, Do takes ownership of req.Body. Retries of a request
// with a body require req.GetBody to return a fresh copy. Requests with a
// method that is not idempotent, such as POST or PATCH, get one attempt
// unless they carry an idempotency key or the client was built with
// WithRetryNonIdempotent. Each attempt follows the HTTP client's redirect
// policy, which may forward the request body on a 307 or 308.
func (c *Client) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("retryrequest: nil request")
	}
	if ctx == nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errors.New("retryrequest: nil context")
	}
	resp, _, err := c.do(ctx, req, nil)
	return resp, err
}

// retryCall holds state for one logical request, shared only by its attempts.
type retryCall struct {
	client     *Client
	request    *http.Request // Template with defaults and a stable idempotency key.
	read       readFunc
	schedule   retrySchedule
	started    time.Time
	host       string
	replayable bool
	fallback   bool
	attempts   int
	statusCode int
	lastErr    error
}

// do runs the retry loop. A nil read passes the open response to the caller.
func (c *Client) do(ctx context.Context, req *http.Request, read readFunc) (*http.Response, []byte, error) {
	call := &retryCall{
		client:  c,
		started: time.Now(),
		request: c.requestWithDefaults(ctx, req),
		read:    read,
		schedule: retrySchedule{
			ctx:     ctx,
			BackOff: c.newBackOff(),
			maxWait: c.maxWait,
			capped:  c.maxWaitSet,
		},
	}
	if req.URL != nil {
		call.host = req.URL.Hostname()
	}
	call.replayable = c.prepareReplay(call.request, req.Header) &&
		(req.Body == nil || req.Body == http.NoBody || req.GetBody != nil)

	result, err := backoff.Retry(ctx, call.runAttempt,
		backoff.WithBackOff(&call.schedule),
		backoff.WithMaxTries(c.maxAttempts),
		backoff.WithMaxElapsedTime(c.maxElapsed),
		backoff.WithNotify(call.notify),
	)
	if err != nil {
		return nil, nil, call.failure(err)
	}
	return result.resp, result.payload, nil
}

// backoff calls notify only after checking the attempt and time budgets.
func (r *retryCall) notify(_ error, delay time.Duration) {
	if hook := r.client.onRetry; hook != nil {
		hook(RetryEvent{
			Attempt:    r.attempts,
			Host:       r.host,
			StatusCode: r.statusCode,
			Err:        r.lastErr,
			Elapsed:    time.Since(r.started),
			Delay:      delay,
		})
	}
	if logger := r.client.logger; logger != nil {
		logger.InfoContext(r.request.Context(), "Retrying HTTP request", "host", r.host, "attempt", r.attempts, "wait", delay)
	}
}

func (r *retryCall) failure(err error) error {
	outcome := backoff.AsRetryError(err)
	if outcome == nil {
		return err
	}
	if !errors.Is(outcome.LastErr, errRetry) {
		return outcome.LastErr
	}
	if ctx := r.request.Context(); ctx.Err() != nil {
		return contextError(ctx, r.lastErr)
	}
	// backoff checks the attempt limit before asking the schedule for
	// a delay, and the elapsed-time budget after receiving one.
	failure := r.schedule.stop
	if failure == nil {
		if errors.Is(outcome.Cause, backoff.ErrMaxElapsedTime) {
			failure = &RetryError{Reason: RetryReasonMaxElapsedTime, Wait: r.schedule.wait}
		} else {
			failure = &RetryError{Reason: RetryReasonMaxAttempts}
		}
	}
	failure.Attempts, failure.Err = r.attempts, r.lastErr
	return failure
}

func contextError(ctx context.Context, lastErr error) error {
	cause := context.Cause(ctx)
	if !errors.Is(cause, ctx.Err()) {
		cause = errors.Join(ctx.Err(), cause)
	}
	if lastErr == nil || errors.Is(cause, lastErr) {
		return cause
	}
	return errors.Join(cause, lastErr)
}

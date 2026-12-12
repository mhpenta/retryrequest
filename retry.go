package retryrequest

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v7"
)

// maxErrorBodyBytes bounds the response body kept in a StatusError.
const maxErrorBodyBytes = 4 << 10

// DefaultRetryIf reports whether a transport failure, HTTP status, or buffered
// body read error is retryable. It can be composed with WithRetryIf.
func DefaultRetryIf(resp *http.Response, err error) bool {
	if err != nil {
		if resp == nil {
			return !terminalError(err) && !IsPermanentTransportError(err)
		}
		return resp.StatusCode >= 200 && resp.StatusCode < 300 &&
			!permanentReadError(err) && !errors.Is(err, errUnsupportedCharset)
	}
	if resp == nil {
		return false
	}
	switch resp.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	case http.StatusNotImplemented, http.StatusHTTPVersionNotSupported, http.StatusNetworkAuthenticationRequired:
		return false
	default:
		return resp.StatusCode >= 500 && resp.StatusCode < 600
	}
}

// IsPermanentTransportError reports transport failures that a retry cannot fix:
// a certificate the client rejects, a TLS connection to a server that does not
// speak TLS, a URL scheme the transport does not support, or a malformed
// request that net/http rejects before sending. DNS "no such host" stays
// retryable because some resolvers report it while offline.
func IsPermanentTransportError(err error) bool {
	var (
		verification     *tls.CertificateVerificationError
		unknownAuthority x509.UnknownAuthorityError
		hostname         x509.HostnameError
		invalid          x509.CertificateInvalidError
		record           tls.RecordHeaderError
	)
	if errors.Is(err, http.ErrSchemeMismatch) || errors.As(err, &verification) ||
		errors.As(err, &unknownAuthority) || errors.As(err, &hostname) ||
		errors.As(err, &invalid) || errors.As(err, &record) {
		return true
	}
	// net/http has no sentinels for these. Match the root cause so URL text
	// from a wrapping error cannot affect classification.
	for cause := errors.Unwrap(err); cause != nil; cause = errors.Unwrap(cause) {
		err = cause
	}
	if err == nil {
		return false
	}
	message := err.Error()
	switch message {
	case "http: nil Request.URL", "http: no Host in request URL", "http: invalid Host header",
		"http: Request.RequestURI can't be set in client requests":
		return true
	}
	return strings.HasPrefix(message, `unsupported protocol scheme "`) ||
		strings.HasPrefix(message, "net/http: invalid header ") ||
		strings.HasPrefix(message, "net/http: invalid trailer ") ||
		strings.HasPrefix(message, "net/http: invalid method ")
}

func terminalError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, ErrBodyTooLarge) || errors.Is(err, backoff.ErrPermanent)
}

// permanentReadError reports body failures that would recur on a fresh copy of
// the same response: an oversized body or a body that is not gzip at all.
// Truncation and connection failures mid-body are retryable.
func permanentReadError(err error) bool {
	return terminalError(err) || errors.Is(err, gzip.ErrHeader)
}

// responseError drains a bounded prefix for connection reuse and makes it
// available to the retry predicate after closing the underlying body.
func responseError(resp *http.Response, host string) (*StatusError, error) {
	var raw []byte
	var err error
	// A 101 body is the upgraded connection. Reading it can block indefinitely.
	if resp.StatusCode != http.StatusSwitchingProtocols {
		raw, err = io.ReadAll(io.LimitReader(resp.Body, maxDrainBytes))
	}
	_ = resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	if resp.Request != nil && resp.Request.URL != nil {
		host = resp.Request.URL.Hostname()
	}
	return &StatusError{
		StatusCode: resp.StatusCode,
		Host:       host,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		Header:     resp.Header,
		Body:       errorBodyExcerpt(raw, resp.Header),
	}, err
}

// errorBodyExcerpt returns the start of a failed response's body. A gzip body
// is decompressed as far as the bytes read allow. Keep raw bytes only if
// decoding fails before producing output.
func errorBodyExcerpt(raw []byte, header http.Header) []byte {
	if len(raw) == 0 {
		return nil
	}
	if strings.EqualFold(strings.TrimSpace(header.Get("Content-Encoding")), "gzip") {
		if reader, err := gzip.NewReader(bytes.NewReader(raw)); err == nil {
			// A read error after some output only means the excerpt is partial.
			decoded, err := io.ReadAll(io.LimitReader(reader, maxErrorBodyBytes))
			_ = reader.Close()
			if err == nil || len(decoded) > 0 {
				return decoded
			}
		}
	}
	return bytes.Clone(raw[:min(len(raw), maxErrorBodyBytes)])
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil && seconds <= uint64(math.MaxInt64/time.Second) {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(0, at.Sub(now))
	}
	return -1
}

func (c *Client) defaultBackOff() backoff.BackOff {
	// Jitter over half to all of the base delay, with a one-second initial
	// base that doubles up to maxWait. The midpoint is 3/4 of the base.
	midpoint := c.maxWait - c.maxWait/4
	return &backoff.ExponentialBackOff{
		InitialInterval:     min(750*time.Millisecond, midpoint),
		RandomizationFactor: 1.0 / 3,
		Multiplier:          2,
		MaxInterval:         midpoint,
	}
}

// A status wait is a minimum unless the caller selects a fixed wait for 503.
type statusWait struct {
	delay     time.Duration
	overLimit RetryReason
	exact     bool
}

func (c *Client) waitForStatus(status *StatusError) statusWait {
	switch status.StatusCode {
	case http.StatusTooManyRequests:
		if c.minWaitOn429 > status.RetryAfter {
			return statusWait{delay: c.minWaitOn429, overLimit: RetryReason429WaitTooLong}
		}
	case http.StatusServiceUnavailable:
		if c.waitOn503 > 0 {
			if status.RetryAfter >= 0 {
				return statusWait{delay: status.RetryAfter, overLimit: RetryReasonRetryAfterTooLong, exact: true}
			}
			return statusWait{delay: c.waitOn503, overLimit: RetryReason503WaitTooLong, exact: true}
		}
	default:
		if !c.retryAfterAll {
			return statusWait{}
		}
	}
	return statusWait{delay: status.RetryAfter, overLimit: RetryReasonRetryAfterTooLong}
}

// retrySchedule applies the status policy and request limits to each backoff.
type retrySchedule struct {
	backoff.BackOff
	ctx        context.Context
	maxWait    time.Duration
	capped     bool
	statusWait statusWait
	stop       *RetryError   // Set when this schedule rejects a retry.
	wait       time.Duration // Proposed delay checked by backoff's elapsed-time budget.
}

func (s *retrySchedule) NextBackOff() time.Duration {
	if s.capped && s.statusWait.delay > s.maxWait {
		s.stop = &RetryError{Reason: s.statusWait.overLimit, Wait: s.statusWait.delay, MaxWait: s.maxWait}
		return backoff.Stop
	}
	next := s.BackOff.NextBackOff()
	if next == backoff.Stop {
		s.stop = &RetryError{Reason: RetryReasonBackOffStop}
		return backoff.Stop
	}
	if s.capped {
		next = min(next, s.maxWait)
	}
	s.wait = max(0, next, s.statusWait.delay)
	if s.statusWait.exact {
		s.wait = s.statusWait.delay
	}
	if deadline, ok := s.ctx.Deadline(); ok && time.Until(deadline) <= s.wait {
		s.stop = &RetryError{Reason: RetryReasonContextDeadline, Wait: s.wait}
		return backoff.Stop
	}
	return s.wait
}

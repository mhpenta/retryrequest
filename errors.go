package retryrequest

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

var (
	errRetry         = errors.New("retryable HTTP failure")
	errRateLimitWait = errors.New("waiting for rate limit")
)

// ErrBodyTooLarge identifies a response that exceeds the helper output limit.
var ErrBodyTooLarge = errors.New("HTTP response body too large")

// BodyTooLargeError describes the limit that was exceeded.
type BodyTooLargeError struct {
	Limit int64
}

func (e *BodyTooLargeError) Error() string {
	return fmt.Sprintf("%s: limit is %d bytes", ErrBodyTooLarge, e.Limit)
}

func (e *BodyTooLargeError) Unwrap() error { return ErrBodyTooLarge }

// StatusError describes a non-2xx HTTP response. RetryAfter is negative when
// the header is absent or invalid. Header is the response's header. Body holds
// up to the first 4 KiB of the response body, decompressed when the response
// is gzip-encoded, so a caller can read the server's explanation. Error does
// not include Body, so logging the error does not log response content.
type StatusError struct {
	StatusCode int
	Host       string
	RetryAfter time.Duration
	Header     http.Header
	Body       []byte
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("HTTP request to %s returned status %d %s", e.Host, e.StatusCode, http.StatusText(e.StatusCode))
}

// RetryReason identifies why the client stopped retrying a retryable failure.
// The string values are stable identifiers for logs and metrics.
type RetryReason string

const (
	// RetryReasonMaxAttempts means the last allowed attempt failed.
	RetryReasonMaxAttempts RetryReason = "max_attempts"
	// RetryReasonMaxElapsedTime means another attempt would exceed the retry budget.
	RetryReasonMaxElapsedTime RetryReason = "max_elapsed_time"
	// RetryReasonBackOffStop means the backoff policy returned backoff.Stop.
	RetryReasonBackOffStop RetryReason = "backoff_stop"
	// RetryReasonContextDeadline means the next wait would reach the deadline.
	// Actual cancellation or expiry returns the context error directly.
	RetryReasonContextDeadline RetryReason = "context_deadline"
	// RetryReasonRetryAfterTooLong means the server's Retry-After exceeded the wait cap.
	RetryReasonRetryAfterTooLong RetryReason = "retry_after_too_long"
	// RetryReason429WaitTooLong means the configured 429 minimum exceeded the wait cap.
	RetryReason429WaitTooLong RetryReason = "429_wait_too_long"
	// RetryReason503WaitTooLong means the configured 503 wait exceeded the wait cap.
	RetryReason503WaitTooLong RetryReason = "503_wait_too_long"
)

// RetryError records why retries stopped and wraps the last failure.
// A failure that is not retryable is returned directly.
type RetryError struct {
	Attempts int
	Reason   RetryReason
	Err      error
	Wait     time.Duration // Proposed delay rejected by a budget, deadline or wait cap.
	MaxWait  time.Duration // Wait cap when the proposed delay exceeded it.
}

func (e *RetryError) Error() string {
	message := fmt.Sprintf("HTTP request failed after %d attempts: %v", e.Attempts, e.Err)
	if detail := e.reasonText(); detail != "" {
		message += " (" + detail + ")"
	}
	return message
}

func (e *RetryError) reasonText() string {
	switch e.Reason {
	case RetryReasonMaxAttempts:
		return "maximum attempts reached"
	case RetryReasonMaxElapsedTime:
		return "maximum retry elapsed time exceeded"
	case RetryReasonBackOffStop:
		return "backoff policy stopped retries"
	case RetryReasonContextDeadline:
		return fmt.Sprintf("retry wait of %s would reach the context deadline", e.Wait)
	case RetryReasonRetryAfterTooLong:
		return fmt.Sprintf("Retry-After exceeds maximum wait of %s", e.MaxWait)
	case RetryReason429WaitTooLong:
		return fmt.Sprintf("configured 429 minimum exceeds maximum wait of %s", e.MaxWait)
	case RetryReason503WaitTooLong:
		return fmt.Sprintf("configured 503 wait exceeds maximum wait of %s", e.MaxWait)
	default:
		return string(e.Reason)
	}
}

func (e *RetryError) Unwrap() error { return e.Err }

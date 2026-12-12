# retryrequest

A Go HTTP client that retries transient failures with jittered exponential backoff. Requires Go 1.26.12 or later. On Go 1.27, use 1.27.5 or later for the HTTP security fixes.

```sh
go get github.com/mhpenta/retryrequest
```

```go
client := retryrequest.New()
body, err := client.GetBytes(ctx, "https://example.com/data")
```

`GetBytes` and `PostBytes` read the response within each attempt, so eligible requests can retry an interrupted download. Use `GetReader` to stream a response or `Do(ctx, req)` for a custom request. Close the returned reader or response body. The body helpers limit decoded output to 50 MiB by default.

## Retry policy

- **Failures.** The default policy retries transient transport errors, HTTP 408, 425, 429, and 5xx except 501, 505, and 511.
- **Retry-After.** By default, 429 and 503 honor the header. Pass `WithRetryAfterOnAllStatuses()` to use it as a minimum wait for every HTTP status your policy retries. For example, a 502 with `Retry-After: 60` ends retries immediately under the default 10-second wait cap.
- **Configurable defaults.** Up to four attempts including the first, up to 10 seconds between attempts, and a 30-second budget for scheduling retries. Set a context deadline to bound the entire request.
- **Writes.** POST and PATCH get one attempt by default. If the server honors idempotency keys, set a unique key on the request or use `WithIdempotencyKeyHeader("Idempotency-Key")` to generate one per call. The client ignores shared key defaults from `WithHeader` on these writes. Use `WithRetryNonIdempotent()` only when repeats are harmless. Retrying a request with a body requires `req.GetBody`.
- **Redirects.** The underlying HTTP client handles redirects within an attempt. A 307 or 308 can forward a POST with its body. To restrict redirects, pass an `http.Client` with a `CheckRedirect` policy to `WithHTTPClient`.

Use `errors.As` to inspect a non-2xx response as `*retryrequest.StatusError`. When retries run out, `*retryrequest.RetryError` records the attempt count and wraps the last failure.

## Observing retries

`WithOnRetry` runs once for each scheduled retry, immediately before the wait. The callback runs synchronously and can run concurrently across requests. Keep it brief. `event.Err` holds the actual failure and may contain sensitive data. A status code of zero means no response arrived. A 2xx code indicates a body read or decoding failure.

```go
client := retryrequest.New(retryrequest.WithOnRetry(func(event retryrequest.RetryEvent) {
	slog.Info("Retry scheduled", "host", event.Host, "attempt", event.Attempt,
		"status", event.StatusCode, "elapsed", event.Elapsed, "delay", event.Delay)
}))

_, err := client.GetBytes(ctx, url)
var stopped *retryrequest.RetryError
if errors.As(err, &stopped) && stopped.Reason == retryrequest.RetryReasonRetryAfterTooLong {
	slog.Info("Server requested a longer wait", "wait", stopped.Wait, "cap", stopped.MaxWait)
}
```

`RetryError.Reason` now uses [typed constants](errors.go). Compare those constants directly in place of matching message text. Attempt exhaustion and a custom backoff returning `backoff.Stop` have distinct reasons. `RetryReasonContextDeadline` means the next wait would reach the deadline. For a context that has already ended, use `errors.Is` with `context.Canceled` or `context.DeadlineExceeded`.

## SEC EDGAR example

`WithRateLimiting(10, 10)` gives the client 10 round trips per second on average, with bursts of up to 10. Reuse the client across filing downloads so retries and redirects share that limit. Replace the sample User-Agent with your organization and contact email.

```go
import (
	"log/slog"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/mhpenta/retryrequest"
)

func NewSECClient() *retryrequest.Client {
	return retryrequest.New(
		retryrequest.WithRateLimiting(10, 10),
		retryrequest.WithLongBackOffOn429(601*time.Second),
		retryrequest.WithWaitOn503(2*time.Minute),
		retryrequest.WithUserAgent("ACME Corp admin@acme.com"),
		retryrequest.WithUnlimitedAttempts(),
		retryrequest.WithMaxElapsedTime(4*time.Hour),
		retryrequest.WithBackOff(func() backoff.BackOff {
			return &backoff.ExponentialBackOff{
				InitialInterval:     15 * time.Second,
				Multiplier:          2,
				MaxInterval:         16 * time.Minute,
				RandomizationFactor: 0.1,
			}
		}),
		retryrequest.WithPerAttemptTimeout(6*time.Minute),
		retryrequest.WithMaxBodyBytes(500<<20),
		retryrequest.WithLogger(slog.Default()),
	)
}
```

[Configuration options](options.go) · [MIT license](LICENSE)

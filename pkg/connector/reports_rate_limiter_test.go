package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
	reportsAdmin "google.golang.org/api/admin/reports/v1"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// unlimitedRateLimiter returns a limiter whose Wait() never blocks, so tests exercise only the
// retry/timeout policy in retryListActivities, not the token bucket.
func unlimitedRateLimiter() *reportsRateLimiter {
	return newReportsRateLimiter(1_000_000)
}

// blockingCall returns a listActivitiesFunc that, on each call, either sleeps for delay and
// returns results[callIndex] (nil error means success), or returns ctx.Err() if ctx is done
// first — mirroring how the real Reports API client responds to context cancellation.
func blockingCall(delay time.Duration, results ...error) (listActivitiesFunc, *int32) {
	var calls int32
	fn := func(ctx context.Context, userKey, applicationName, eventName, startTime, pageToken, filters string, maxResults int64) (*reportsAdmin.Activities, error) {
		idx := atomic.AddInt32(&calls, 1) - 1
		select {
		case <-time.After(delay):
			var err error
			if int(idx) < len(results) {
				err = results[idx]
			}
			if err != nil {
				return nil, err
			}
			return &reportsAdmin.Activities{}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return fn, &calls
}

// blockingCallWithDelays is blockingCall but each call gets its own delay from delays (the last
// entry repeats if there are more calls than delays), so a test can make the first attempt hang
// and later attempts return quickly. On a ctx timeout, the returned error is ctx.Err() as-is; use
// blockingCallWithDelaysWrapped to pin a production-shaped wrapping of that error instead.
func blockingCallWithDelays(delays []time.Duration, results ...error) (listActivitiesFunc, *int32) {
	return blockingCallWithDelaysWrapped(delays, func(err error) error { return err }, results...)
}

// blockingCallWithDelaysWrapped is blockingCallWithDelays, but passes a ctx timeout's error
// through wrapCtxErr before returning it — e.g. to mirror how net/http's transport wraps a
// context error in a *url.Error, so tests can pin that errors.Is still unwraps it correctly.
func blockingCallWithDelaysWrapped(delays []time.Duration, wrapCtxErr func(error) error, results ...error) (listActivitiesFunc, *int32) {
	var calls int32
	fn := func(ctx context.Context, userKey, applicationName, eventName, startTime, pageToken, filters string, maxResults int64) (*reportsAdmin.Activities, error) {
		idx := int(atomic.AddInt32(&calls, 1) - 1)
		delay := delays[len(delays)-1]
		if idx < len(delays) {
			delay = delays[idx]
		}
		select {
		case <-time.After(delay):
			var err error
			if idx < len(results) {
				err = results[idx]
			}
			if err != nil {
				return nil, err
			}
			return &reportsAdmin.Activities{}, nil
		case <-ctx.Done():
			return nil, wrapCtxErr(ctx.Err())
		}
	}
	return fn, &calls
}

func rateLimitedGoogleErr() error {
	return &googleapi.Error{Code: http.StatusTooManyRequests}
}

// productionWrappedRateLimitErr mirrors what client.ListActivities actually returns for a 429:
// wrapGoogleApiErrorWithContext joins a gRPC status with the original *googleapi.Error, rather
// than returning the bare *googleapi.Error the other tests use.
func productionWrappedRateLimitErr() error {
	return errors.Join(status.Error(codes.Unavailable, "rate limited"), &googleapi.Error{Code: http.StatusTooManyRequests})
}

// requestRate403Err is the 403 Google returns when the Reports filter-query rate limit is hit,
// instead of the documented 503.
func requestRate403Err() *googleapi.Error {
	return &googleapi.Error{
		Code:    http.StatusForbidden,
		Message: "Request rate higher than configured.",
		Errors:  []googleapi.ErrorItem{{Reason: "quotaExceeded", Message: "Request rate higher than configured."}},
	}
}

// productionWrapped403Err mirrors what client.ListActivities returns for a request-rate 403.
func productionWrapped403Err() error {
	return errors.Join(status.Error(codes.Unavailable, "rate limited"), requestRate403Err())
}

const requestRate403Body = `{"error":{"code":403,"message":"Request rate higher than configured.",` +
	`"errors":[{"message":"Request rate higher than configured.","domain":"usageLimits","reason":"quotaExceeded"}]}}`

// newReportsClientForTest serves Reports activities.list from handler through the real client,
// so errors carry production wrapping.
func newReportsClientForTest(t *testing.T, handler http.HandlerFunc) *gwclient.GoogleWorkspaceClient {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &gwclient.GoogleWorkspaceClient{ReportService: newReportsServiceForTest(t, server.URL, server.Client())}
}

func TestRetryListActivities_Throttle403(t *testing.T) {
	const (
		initialBackoff = time.Millisecond
		maxBackoff     = 200 * time.Millisecond
		throttleFloor  = 5 * time.Millisecond
	)

	t.Run("retries a request-rate quotaExceeded 403 and then succeeds", func(t *testing.T) {
		call, calls := blockingCall(0, requestRate403Err())
		_, err := retryListActivities(context.Background(), unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, throttleFloor, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls, got %d", got)
		}
	})

	t.Run("retries the 403 as returned by the real client", func(t *testing.T) {
		var calls int32
		client := newReportsClientForTest(t, func(w http.ResponseWriter, r *http.Request) {
			if atomic.AddInt32(&calls, 1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(requestRate403Body))
				return
			}
			_, _ = w.Write([]byte(`{"items":[]}`))
		})

		_, err := retryListActivities(context.Background(), unlimitedRateLimiter(), client.ListActivities, 0, 5, initialBackoff, maxBackoff, throttleFloor,
			"u", "saml", "login_success", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if got := atomic.LoadInt32(&calls); got != 2 {
			t.Fatalf("expected 2 calls, got %d", got)
		}
	})

	t.Run("persistent 403 from the real client surfaces as Unavailable after maxRetries", func(t *testing.T) {
		var calls int32
		client := newReportsClientForTest(t, func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&calls, 1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(requestRate403Body))
		})

		_, err := retryListActivities(context.Background(), unlimitedRateLimiter(), client.ListActivities, 0, 2, initialBackoff, maxBackoff, throttleFloor,
			"u", "saml", "login_success", "", "", "", 10)
		if err == nil {
			t.Fatalf("expected an error after exhausting retries")
		}
		if got := atomic.LoadInt32(&calls); got != 3 {
			t.Fatalf("expected 3 calls (1 initial + 2 retries), got %d", got)
		}
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable, got %v (%v)", got, err)
		}
		var gerr *googleapi.Error
		if !errors.As(err, &gerr) || gerr.Code != http.StatusForbidden {
			t.Fatalf("expected the *googleapi.Error to remain reachable, got %v", err)
		}
		if !strings.Contains(err.Error(), "persisted after 3 attempts") {
			t.Fatalf("expected the retries-exhausted context, got %v", err)
		}
	})

	t.Run("does not retry a daily quotaExceeded 403", func(t *testing.T) {
		daily := &googleapi.Error{
			Code:    http.StatusForbidden,
			Message: "Quota exceeded per day.",
			Errors:  []googleapi.ErrorItem{{Reason: "quotaExceeded"}},
		}
		call, calls := blockingCall(0, daily, nil)
		_, err := retryListActivities(context.Background(), unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, throttleFloor, "u", "app", "event", "", "", "", 10)
		if !errors.Is(err, daily) {
			t.Fatalf("expected the daily quota error back unretried, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 1 {
			t.Fatalf("expected exactly 1 call, got %d", got)
		}
	})

	t.Run("retries a userRateLimitExceeded 403", func(t *testing.T) {
		e := &googleapi.Error{Code: http.StatusForbidden, Errors: []googleapi.ErrorItem{{Reason: "userRateLimitExceeded"}}}
		call, calls := blockingCall(0, e)
		_, err := retryListActivities(context.Background(), unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, throttleFloor, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls, got %d", got)
		}
	})

	t.Run("applies the throttle floor to throttle errors but not to 503", func(t *testing.T) {
		const floor = 30 * time.Millisecond

		call, _ := blockingCall(0, requestRate403Err(), requestRate403Err())
		start := time.Now()
		if _, err := retryListActivities(context.Background(), unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, floor, "u", "app", "event", "", "", "", 10); err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if elapsed := time.Since(start); elapsed < 2*floor {
			t.Fatalf("expected two throttle retries to wait at least %v, took %v", 2*floor, elapsed)
		}

		unavailable := &googleapi.Error{Code: http.StatusServiceUnavailable}
		call, _ = blockingCall(0, unavailable, unavailable)
		start = time.Now()
		if _, err := retryListActivities(context.Background(), unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, floor, "u", "app", "event", "", "", "", 10); err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 2*floor {
			t.Fatalf("expected 503 retries to skip the throttle floor, took %v", elapsed)
		}
	})
}

func TestThrottleSleep(t *testing.T) {
	const (
		floor   = 10 * time.Millisecond
		hintCap = 50 * time.Millisecond
	)
	withRetryInfo := func(delay string) *googleapi.Error {
		e := requestRate403Err()
		e.Details = []interface{}{map[string]interface{}{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": delay}}
		return e
	}

	if got := throttleSleep(time.Millisecond, floor, hintCap, requestRate403Err()); got != floor {
		t.Fatalf("expected the floor, got %v", got)
	}
	if got := throttleSleep(40*time.Millisecond, floor, hintCap, requestRate403Err()); got != 40*time.Millisecond {
		t.Fatalf("expected a backoff above the floor to be kept, got %v", got)
	}
	if got := throttleSleep(time.Millisecond, floor, hintCap, withRetryInfo("0.02s")); got != 20*time.Millisecond {
		t.Fatalf("expected RetryInfo above the floor to be honored, got %v", got)
	}
	if got := throttleSleep(time.Millisecond, floor, hintCap, withRetryInfo("30s")); got != hintCap {
		t.Fatalf("expected RetryInfo to be capped at the hint cap, got %v", got)
	}
	if got := throttleSleep(time.Millisecond, floor, reportsThrottleHintCap, withRetryInfo("45s")); got != 45*time.Second {
		t.Fatalf("expected a RetryInfo above reportsMaxBackoff but within the quota window to be honored, got %v", got)
	}
}

func TestRetryListActivities_ThrottleNearDeadline(t *testing.T) {
	const (
		initialBackoff = time.Millisecond
		maxBackoff     = 200 * time.Millisecond
		throttleFloor  = time.Second
	)

	t.Run("fails fast with the throttle error when the wait would outlast the deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		call, calls := blockingCall(0, productionWrapped403Err())
		start := time.Now()
		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, throttleFloor, "u", "app", "event", "", "", "", 10)
		if elapsed := time.Since(start); elapsed >= 100*time.Millisecond {
			t.Fatalf("expected to return before the deadline, took %v", elapsed)
		}
		if got := atomic.LoadInt32(calls); got != 1 {
			t.Fatalf("expected exactly 1 call, got %d", got)
		}
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable, got %v (%v)", got, err)
		}
		if !strings.Contains(err.Error(), "persisted after 1 attempts") {
			t.Fatalf("expected the rate-limit context, got %v", err)
		}
	})

	t.Run("keeps the throttle error when ctx is cancelled during the wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		call, _ := blockingCall(0, productionWrapped403Err())
		time.AfterFunc(20*time.Millisecond, cancel)
		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, throttleFloor, "u", "app", "event", "", "", "", 10)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable to survive cancellation, got %v (%v)", got, err)
		}
	})
}

func TestRetryListActivities(t *testing.T) {
	const (
		perAttemptTimeout = 20 * time.Millisecond
		initialBackoff    = 5 * time.Millisecond
		maxBackoff        = 20 * time.Millisecond
	)

	t.Run("succeeds on first attempt without retry", func(t *testing.T) {
		call, calls := blockingCall(0)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected success, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 1 {
			t.Fatalf("expected 1 call, got %d", got)
		}
	})

	t.Run("retries a rate-limited error and then succeeds", func(t *testing.T) {
		call, calls := blockingCall(0, rateLimitedGoogleErr())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls, got %d", got)
		}
	})

	t.Run("fails immediately on a non-retryable error", func(t *testing.T) {
		nonRetryable := &googleapi.Error{Code: http.StatusForbidden}
		call, calls := blockingCall(0, nonRetryable, nil)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if !errors.Is(err, nonRetryable) {
			t.Fatalf("expected the non-retryable error back, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 1 {
			t.Fatalf("expected exactly 1 call (no retry), got %d", got)
		}
	})

	t.Run("retries when only attemptCtx's own timeout fires (hung attempt)", func(t *testing.T) {
		// First call sleeps past perAttemptTimeout so attemptCtx fires; the outer ctx has a much
		// longer deadline and is still alive. Second call returns quickly and succeeds.
		call, calls := blockingCallWithDelays([]time.Duration{perAttemptTimeout * 3, 0})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected the hung attempt to be retried and eventually succeed, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls (initial hung attempt + retry), got %d", got)
		}
	})

	t.Run("returns immediately when the caller's own ctx is also done", func(t *testing.T) {
		// Outer ctx deadline is shorter than perAttemptTimeout, so when attemptCtx fires it is
		// because the caller's own deadline expired, not attemptCtx's independent timeout.
		outerDeadline := perAttemptTimeout / 4
		call, calls := blockingCall(perAttemptTimeout * 3)
		ctx, cancel := context.WithTimeout(context.Background(), outerDeadline)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 1 {
			t.Fatalf("expected exactly 1 call (no retry once caller's ctx is done), got %d", got)
		}
	})

	t.Run("imposes no per-attempt timeout when perAttemptTimeout is 0, even with a deadline-bearing ctx", func(t *testing.T) {
		// perAttemptTimeout == 0 must disable the sub-timeout on its own terms, regardless of
		// whether ctx happens to carry a deadline (e.g. a future SDK change attaches one to the
		// sync context) — this is what listActivitiesRateLimited (used by app_login.go) relies
		// on to stay unbounded.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		wantDeadline, _ := ctx.Deadline()

		var gotDeadline time.Time
		var gotHasDeadline bool
		call := func(ctx context.Context, userKey, applicationName, eventName, startTime, pageToken, filters string, maxResults int64) (*reportsAdmin.Activities, error) {
			gotDeadline, gotHasDeadline = ctx.Deadline()
			time.Sleep(perAttemptTimeout * 3)
			return &reportsAdmin.Activities{}, nil
		}

		start := time.Now()
		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, 0, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected success, got %v", err)
		}
		// attemptCtx must be ctx itself (same deadline as the caller's own, not a new shorter
		// one), proving perAttemptTimeout==0 disabled the sub-timeout rather than the caller
		// simply having no deadline to begin with.
		if !gotHasDeadline || !gotDeadline.Equal(wantDeadline) {
			t.Fatalf("expected attemptCtx to carry the caller's own deadline unchanged, got hasDeadline=%v deadline=%v want=%v", gotHasDeadline, gotDeadline, wantDeadline)
		}
		if elapsed := time.Since(start); elapsed < perAttemptTimeout*3 {
			t.Fatalf("expected the call to run past perAttemptTimeout uninterrupted, only took %v", elapsed)
		}
	})

	t.Run("retries a rate-limited error wrapped the way production code wraps it", func(t *testing.T) {
		// Pins the contract that isRetryableReportsError's errors.As still finds the
		// *googleapi.Error inside wrapGoogleApiErrorWithContext's errors.Join, not just a bare
		// *googleapi.Error.
		call, calls := blockingCall(0, productionWrappedRateLimitErr())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected eventual success, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls, got %d", got)
		}
	})

	t.Run("retries a hung attempt whose timeout arrives wrapped like production's transport error", func(t *testing.T) {
		// Pins the contract that hungAttempt's errors.Is still finds context.DeadlineExceeded
		// inside a *url.Error, not just a bare context error.
		call, calls := blockingCallWithDelaysWrapped([]time.Duration{perAttemptTimeout * 3, 0}, func(err error) error {
			return &url.Error{Op: "Get", URL: "https://example.com", Err: err}
		})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 5, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err != nil {
			t.Fatalf("expected the wrapped hung attempt to be retried and eventually succeed, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls (initial hung attempt + retry), got %d", got)
		}
	})

	t.Run("tags errHungLookup when the outer ctx cuts the final attempt short after prior hangs", func(t *testing.T) {
		// attempt 0 hangs (genuine hungAttempt); by attempt 1 the outer ctx has too little time
		// left for its own 200ms budget, so it gets clipped by the outer ctx instead. Durations
		// are scaled up 10x so scheduler/GC jitter can't flip which deadline fires first.
		const localPerAttemptTimeout = 200 * time.Millisecond
		const localInitialBackoff = 30 * time.Millisecond
		const localMaxBackoff = 100 * time.Millisecond
		call, calls := blockingCallWithDelays([]time.Duration{localPerAttemptTimeout * 3, localPerAttemptTimeout * 3})
		ctx, cancel := context.WithTimeout(context.Background(), 330*time.Millisecond)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, localPerAttemptTimeout, 5, localInitialBackoff, localMaxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if !errors.Is(err, errHungLookup) {
			t.Fatalf("expected errHungLookup (every attempt was a hang, outer ctx just ran out), got %v", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected errHungLookup to still wrap the underlying DeadlineExceeded, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls (initial hung attempt + a second cut short by the outer ctx), got %d", got)
		}
	})

	t.Run("does not tag errHungLookup when a real error preceded the final hang", func(t *testing.T) {
		// A real 429 on attempt 0 flips allHungSoFar false; attempt 1 then hangs and exhausts
		// maxRetries=1 — the bare, untagged error must come back despite looking like the case above.
		call, calls := blockingCallWithDelays([]time.Duration{0, perAttemptTimeout * 3}, rateLimitedGoogleErr())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 1, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if errors.Is(err, errHungLookup) {
			t.Fatalf("expected the bare error, not errHungLookup, since a real error preceded the hang: %v", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected the final error to still be DeadlineExceeded-shaped, got %v", err)
		}
		if got := atomic.LoadInt32(calls); got != 2 {
			t.Fatalf("expected 2 calls (1 real error + 1 hung attempt exhausting maxRetries=1), got %d", got)
		}
	})

	t.Run("stops after maxRetries and returns the last error", func(t *testing.T) {
		retryable := rateLimitedGoogleErr()
		call, calls := blockingCall(0, retryable, retryable, retryable)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		_, err := retryListActivities(ctx, unlimitedRateLimiter(), call, perAttemptTimeout, 2, initialBackoff, maxBackoff, 0, "u", "app", "event", "", "", "", 10)
		if err == nil {
			t.Fatalf("expected an error after exhausting retries")
		}
		if got := atomic.LoadInt32(calls); got != 3 {
			t.Fatalf("expected 3 calls (1 initial + 2 retries), got %d", got)
		}
	})
}

// TestReportsRateLimiter_AvailableTokens drives the limiter with a fake clock so refill math is
// exact, pinning that AvailableTokens() reflects spends and refills without spending a token
// itself, and caps at maxTokens.
func TestReportsRateLimiter_AvailableTokens(t *testing.T) {
	l := newReportsRateLimiter(60) // 1 token/second, easy math
	fakeNow := l.lastRefill
	l.now = func() time.Time { return fakeNow }

	if got := l.AvailableTokens(); got != 60 {
		t.Fatalf("expected a fresh limiter to start full, got %v", got)
	}

	for i := 0; i < 10; i++ {
		if err := l.Wait(context.Background()); err != nil {
			t.Fatalf("unexpected error spending token %d: %v", i, err)
		}
	}
	if got := l.AvailableTokens(); got != 50 {
		t.Fatalf("expected 50 tokens after spending 10 (peek must not itself spend one), got %v", got)
	}

	fakeNow = fakeNow.Add(5 * time.Second)
	if got := l.AvailableTokens(); got != 55 {
		t.Fatalf("expected refill to add 5 tokens after 5s at 1/s, got %v", got)
	}

	fakeNow = fakeNow.Add(time.Hour)
	if got := l.AvailableTokens(); got != 60 {
		t.Fatalf("expected refill to cap at maxTokens (60), got %v", got)
	}
}

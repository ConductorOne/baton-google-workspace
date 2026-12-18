package client

import (
	"testing"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWrapGoogleApiErrorWithContext_403Throttle(t *testing.T) {
	t.Run("userRateLimitExceeded reclassifies to Unavailable, not PermissionDenied", func(t *testing.T) {
		e := &googleapi.Error{
			Code:    403,
			Message: "User Rate Limit Exceeded",
			Errors:  []googleapi.ErrorItem{{Reason: errorReasonUserRateLimitExceeded, Message: "User Rate Limit Exceeded"}},
		}
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.Unavailable, st.Code())
	})

	t.Run("userRateLimitExceeded carries a synthesized RateLimitDescription - ExtractRateLimitData only populates one for 429", func(t *testing.T) {
		e := &googleapi.Error{
			Code:    403,
			Message: "User Rate Limit Exceeded",
			Errors:  []googleapi.ErrorItem{{Reason: errorReasonUserRateLimitExceeded}},
		}
		before := time.Now()
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)

		var found *v2.RateLimitDescription
		for _, d := range st.Details() {
			if rl, ok := d.(*v2.RateLimitDescription); ok {
				found = rl
			}
		}
		require.NotNil(t, found, "expected a RateLimitDescription detail on the reclassified 403")
		require.Equal(t, v2.RateLimitDescription_STATUS_OVERLIMIT, found.GetStatus())
		require.EqualValues(t, 0, found.GetRemaining())
		require.True(t, found.GetResetAt().AsTime().After(before), "ResetAt should be in the future")
	})

	t.Run("quotaExceeded without rate evidence stays PermissionDenied", func(t *testing.T) {
		e := &googleapi.Error{
			Code:   403,
			Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}},
		}
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.PermissionDenied, st.Code())
	})

	t.Run("quotaExceeded with a request-rate message reclassifies to Unavailable with a per-minute reset", func(t *testing.T) {
		e := requestRateQuotaExceeded()
		before := time.Now()
		wrapped := wrapGoogleApiErrorWithContext(e, "failed to list saml activities")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.Unavailable, st.Code())

		var found *v2.RateLimitDescription
		for _, d := range st.Details() {
			if rl, ok := d.(*v2.RateLimitDescription); ok {
				found = rl
			}
		}
		require.NotNil(t, found)
		resetIn := found.GetResetAt().AsTime().Sub(before)
		require.InDelta(t, time.Minute.Seconds(), resetIn.Seconds(), 5)
	})

	for _, tc := range []struct {
		name string
		e    *googleapi.Error
		want codes.Code
	}{
		{
			name: "quotaExceeded with a daily message stays PermissionDenied",
			e: &googleapi.Error{Code: 403, Message: "Request rate higher than configured per day.",
				Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}}},
			want: codes.PermissionDenied,
		},
		{
			name: "quotaExceeded with daily quota metadata stays PermissionDenied",
			e: &googleapi.Error{Code: 403, Message: "Quota exceeded.",
				Details: []interface{}{quotaErrorInfo(errorInfoReasonQuotaExceeded, "1/d/{project}")}},
			want: codes.PermissionDenied,
		},
		{
			name: "quotaExceeded with per-minute quota metadata reclassifies to Unavailable",
			e: &googleapi.Error{Code: 403, Message: "Quota exceeded.",
				Errors:  []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}},
				Details: []interface{}{quotaErrorInfo(errorInfoReasonQuotaExceeded, "1/min/{project}/{user}")}},
			want: codes.Unavailable,
		},
		{
			name: "ErrorInfo QUOTA_EXCEEDED with a request-rate message reclassifies to Unavailable",
			e: &googleapi.Error{Code: 403, Message: "Request rate higher than configured.",
				Details: []interface{}{map[string]interface{}{"reason": errorInfoReasonQuotaExceeded}}},
			want: codes.Unavailable,
		},
		{
			name: "a request-rate message without a quotaExceeded reason stays PermissionDenied",
			e: &googleapi.Error{Code: 403, Message: "Request rate higher than configured.",
				Errors: []googleapi.ErrorItem{{Reason: "forbidden"}}},
			want: codes.PermissionDenied,
		},
		{
			name: "429 quotaExceeded keeps the 429 Unavailable path",
			e: &googleapi.Error{Code: 429, Message: "Request rate higher than configured.",
				Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}}},
			want: codes.Unavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, ok := status.FromError(wrapGoogleApiErrorWithContext(tc.e, "test"))
			require.True(t, ok)
			require.Equal(t, tc.want, st.Code())
		})
	}

	t.Run("structured ErrorInfo RATE_LIMIT_EXCEEDED reclassifies to Unavailable", func(t *testing.T) {
		e := &googleapi.Error{
			Code:    403,
			Details: []interface{}{map[string]interface{}{"reason": errorInfoReasonRateLimitExceeded}},
		}
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.Unavailable, st.Code())
	})

	t.Run("a genuine 403 with no throttle reason stays PermissionDenied", func(t *testing.T) {
		e := &googleapi.Error{
			Code:    403,
			Message: "Not Authorized to access this resource/api",
			Errors:  []googleapi.ErrorItem{{Reason: "forbidden"}},
		}
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.PermissionDenied, st.Code())
	})

	t.Run("a 403 with no Errors/Details at all stays PermissionDenied", func(t *testing.T) {
		e := &googleapi.Error{Code: 403, Message: "Forbidden"}
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.PermissionDenied, st.Code())
	})

	t.Run("429 rateLimitExceeded is still Unavailable, unaffected by this change", func(t *testing.T) {
		e := &googleapi.Error{
			Code:   429,
			Errors: []googleapi.ErrorItem{{Reason: errorReasonRateLimitExceeded}},
		}
		wrapped := wrapGoogleApiErrorWithContext(e, "test")
		st, ok := status.FromError(wrapped)
		require.True(t, ok)
		require.Equal(t, codes.Unavailable, st.Code())
	})
}

func TestIsThrottled(t *testing.T) {
	require.True(t, isThrottled(&googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: errorReasonUserRateLimitExceeded}}}))
	require.False(t, isThrottled(&googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}}}),
		"quotaExceeded is deliberately excluded from throttleReasons - not reliably transient")
	require.True(t, isThrottled(&googleapi.Error{Code: 403, Details: []interface{}{map[string]interface{}{"reason": errorInfoReasonRateLimitExceeded}}}))
	require.False(t, isThrottled(&googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: "forbidden"}}}))
	require.False(t, isThrottled(&googleapi.Error{Code: 403}))
	// isThrottled now self-scopes to 403 (matching isCloudIdentityAPIDisabledError's
	// pattern) - the same throttle reason on a different status code must not match.
	require.False(t, isThrottled(&googleapi.Error{Code: 429, Errors: []googleapi.ErrorItem{{Reason: errorReasonRateLimitExceeded}}}))
}

func requestRateQuotaExceeded() *googleapi.Error {
	return &googleapi.Error{
		Code:    403,
		Message: "Request rate higher than configured.",
		Errors:  []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded, Message: "Request rate higher than configured."}},
	}
}

func quotaErrorInfo(reason, quotaUnit string) map[string]interface{} {
	return map[string]interface{}{
		"@type":    "type.googleapis.com/google.rpc.ErrorInfo",
		"reason":   reason,
		"metadata": map[string]interface{}{"quota_unit": quotaUnit},
	}
}

func TestIsTransientQuotaExceededAndIsRetryableThrottle403(t *testing.T) {
	for _, tc := range []struct {
		name          string
		e             *googleapi.Error
		wantTransient bool
		wantRetryable bool
	}{
		{name: "request-rate message", e: requestRateQuotaExceeded(), wantTransient: true, wantRetryable: true},
		{name: "rate message only on the error item", e: &googleapi.Error{Code: 403,
			Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded, Message: "Request rate higher than configured."}}},
			wantTransient: true, wantRetryable: true},
		{name: "per-minute metadata", e: &googleapi.Error{Code: 403,
			Details: []interface{}{quotaErrorInfo(errorInfoReasonQuotaExceeded, "1/min/{project}")}},
			wantTransient: true, wantRetryable: true},
		{name: "bare quotaExceeded", e: &googleapi.Error{Code: 403,
			Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}}}},
		{name: "daily metadata overrides rate message", e: &googleapi.Error{Code: 403, Message: "Request rate higher than configured.",
			Details: []interface{}{quotaErrorInfo(errorInfoReasonQuotaExceeded, "1/d/{project}")}}},
		{name: "rate message without quotaExceeded reason", e: &googleapi.Error{Code: 403, Message: "Request rate higher than configured.",
			Errors: []googleapi.ErrorItem{{Reason: "forbidden"}}}},
		{name: "non-403 code", e: &googleapi.Error{Code: 429, Message: "Request rate higher than configured.",
			Errors: []googleapi.ErrorItem{{Reason: errorReasonQuotaExceeded}}}},
		{name: "userRateLimitExceeded is retryable but not quotaExceeded", e: &googleapi.Error{Code: 403,
			Errors: []googleapi.ErrorItem{{Reason: errorReasonUserRateLimitExceeded}}}, wantRetryable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantTransient, isTransientQuotaExceeded(tc.e))
			require.Equal(t, tc.wantRetryable, IsRetryableThrottle403(tc.e))
		})
	}
}

func TestRetryDelayFromDetails(t *testing.T) {
	retryInfo := func(delay interface{}) *googleapi.Error {
		return &googleapi.Error{Code: 403, Details: []interface{}{
			map[string]interface{}{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": delay},
		}}
	}

	d, ok := RetryDelayFromDetails(retryInfo("30s"))
	require.True(t, ok)
	require.Equal(t, 30*time.Second, d)

	_, ok = RetryDelayFromDetails(retryInfo("soon"))
	require.False(t, ok)

	_, ok = RetryDelayFromDetails(retryInfo(30))
	require.False(t, ok)

	_, ok = RetryDelayFromDetails(&googleapi.Error{Code: 403})
	require.False(t, ok)

	_, ok = RetryDelayFromDetails(&googleapi.Error{Code: 403, Details: []interface{}{
		map[string]interface{}{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "retryDelay": "30s"},
	}})
	require.False(t, ok)
}

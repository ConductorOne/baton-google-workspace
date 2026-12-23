package client

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/ratelimit"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// wrapGoogleApiErrorWithContext wraps a googleapi.Error with rate limit information and an optional context message.
// The context message is prepended to the error message while preserving the gRPC status code.
// If the error is not a googleapi.Error, it returns the error unchanged.
func wrapGoogleApiErrorWithContext(err error, contextMsg string) error {
	var e *googleapi.Error
	if ok := errors.As(err, &e); !ok {
		return err
	}

	switch e.Code {
	case http.StatusBadRequest:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.InvalidArgument, contextMsg, e, err)
	case http.StatusUnauthorized:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Unauthenticated, contextMsg, e, err)
	case http.StatusForbidden:
		// 403 can also carry Google's rate-limit reasons (Directory and Reports both do, despite
		// docs naming 429/503). Only quotaExceeded with per-minute rate evidence is included, since
		// daily/allocation quota exhaustion is not transient. ExtractRateLimitData only handles 429.
		if isThrottled(e) {
			return wrapGoogleApiErrorWithRateLimitInfoDetail(codes.Unavailable, contextMsg, e, throttled403RateLimitDescription(throttle403Window), err)
		}
		if isTransientQuotaExceeded(e) {
			return wrapGoogleApiErrorWithRateLimitInfoDetail(codes.Unavailable, contextMsg, e, throttled403RateLimitDescription(quotaExceededRateWindow), err)
		}
		return wrapGoogleApiErrorWithRateLimitInfo(codes.PermissionDenied, contextMsg, e, err)
	case http.StatusNotFound:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.NotFound, contextMsg, e, err)
	case http.StatusRequestTimeout:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.DeadlineExceeded, contextMsg, e, err)
	case http.StatusConflict:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Aborted, contextMsg, e, err)
	case http.StatusGone:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.NotFound, contextMsg, e, err)
	case http.StatusPreconditionFailed:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.FailedPrecondition, contextMsg, e, err)
	case http.StatusTooManyRequests:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Unavailable, contextMsg, e, err)
	case http.StatusNotImplemented:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Unimplemented, contextMsg, e, err)
	case http.StatusServiceUnavailable:
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Unavailable, contextMsg, e, err)
	}

	if e.Code >= 500 && e.Code <= 599 {
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Unavailable, contextMsg, e, err)
	}

	if e.Code < 200 || e.Code >= 300 {
		return wrapGoogleApiErrorWithRateLimitInfo(codes.Unknown, contextMsg, e, errors.Join(fmt.Errorf("unexpected status code: %d", e.Code), err))
	}

	contextErr := err
	if contextMsg != "" {
		contextErr = errors.Join(fmt.Errorf("%s", contextMsg), err)
	}
	return errors.Join(
		fmt.Errorf("unexpected status code: %d", e.Code),
		contextErr,
	)
}

// Reason strings (legacy ErrorItem and structured ErrorInfo) indicating rate
// limiting on a 403. The quotaExceeded reasons are gated by isTransientQuotaExceeded.
const (
	errorReasonUserRateLimitExceeded = "userRateLimitExceeded"
	errorReasonQuotaExceeded         = "quotaExceeded"
	errorReasonRateLimitExceeded     = "rateLimitExceeded"
	errorInfoReasonRateLimitExceeded = "RATE_LIMIT_EXCEEDED"
	errorInfoReasonQuotaExceeded     = "QUOTA_EXCEEDED"
)

const (
	// throttle403Window is userRateLimitExceeded's documented per-user, per-100-second window
	// (https://developers.google.com/workspace/admin/directory/v1/limits).
	throttle403Window = 100 * time.Second
	// quotaExceededRateWindow matches the per-minute filter-query quota of the Reports API.
	quotaExceededRateWindow = time.Minute
)

// Lowercased markers identifying the quota window of a quotaExceeded error, matched against the
// error messages and ErrorInfo quota metadata (e.g. quota_unit "1/min/{project}/{user}").
var (
	quotaRateMarkers  = []string{"request rate", "/min/", "perminute", "per minute"}
	quotaDailyMarkers = []string{"/d/", "perday", "per day", "daily"}
	quotaMetadataKeys = []string{"quota_unit", "quota_limit", "quota_metric"}
)

// throttleReasons are the 403 reasons always reclassified to codes.Unavailable.
var throttleReasons = map[string]bool{
	errorReasonUserRateLimitExceeded: true,
	errorReasonRateLimitExceeded:     true,
	errorInfoReasonRateLimitExceeded: true,
}

// GoogleAPIErrorReasons returns every reason string carried by e, from both
// the legacy googleapi.ErrorItem list and any structured google.rpc.ErrorInfo
// detail. Exported so pkg/connector can share it (e.g.
// isCloudIdentityAPIDisabledError) instead of duplicating this extraction.
func GoogleAPIErrorReasons(e *googleapi.Error) []string {
	reasons := make([]string, 0, len(e.Errors)+len(e.Details))
	for _, item := range e.Errors {
		reasons = append(reasons, item.Reason)
	}
	for _, detail := range e.Details {
		if m, ok := detail.(map[string]interface{}); ok {
			if reason, ok := m["reason"].(string); ok {
				reasons = append(reasons, reason)
			}
		}
	}
	return reasons
}

// isThrottled reports whether e is Google API rate limiting rather than a
// genuine permissions/delegation failure. Self-checks e.Code == 403 rather
// than trusting the caller to only invoke it from the StatusForbidden branch.
func isThrottled(e *googleapi.Error) bool {
	if e.Code != http.StatusForbidden {
		return false
	}
	for _, reason := range GoogleAPIErrorReasons(e) {
		if throttleReasons[reason] {
			return true
		}
	}
	return false
}

// isTransientQuotaExceeded reports whether e is a 403 quotaExceeded caused by a per-minute rate
// quota (e.g. "Request rate higher than configured."), as opposed to daily or allocation quota
// exhaustion, which is not reclassified because it won't clear within a retry budget.
func isTransientQuotaExceeded(e *googleapi.Error) bool {
	if e.Code != http.StatusForbidden || !hasQuotaExceededReason(e) {
		return false
	}
	evidence := quotaEvidence(e)
	return containsAny(evidence, quotaRateMarkers) && !containsAny(evidence, quotaDailyMarkers)
}

// IsRetryableThrottle403 reports whether a 403 is a transient rate limit. Shared by the error
// classifier and the Reports retry loop so both agree on what is retried.
func IsRetryableThrottle403(e *googleapi.Error) bool {
	return isThrottled(e) || isTransientQuotaExceeded(e)
}

// RetryDelayFromDetails returns the google.rpc.RetryInfo retryDelay carried by e, if any.
func RetryDelayFromDetails(e *googleapi.Error) (time.Duration, bool) {
	for _, detail := range e.Details {
		m, ok := detail.(map[string]interface{})
		if !ok {
			continue
		}
		if t, _ := m["@type"].(string); !strings.HasSuffix(t, "google.rpc.RetryInfo") {
			continue
		}
		raw, ok := m["retryDelay"].(string)
		if !ok {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			continue
		}
		return d, true
	}
	return 0, false
}

func hasQuotaExceededReason(e *googleapi.Error) bool {
	for _, reason := range GoogleAPIErrorReasons(e) {
		if reason == errorReasonQuotaExceeded || reason == errorInfoReasonQuotaExceeded {
			return true
		}
	}
	return false
}

// quotaEvidence collects the lowercased messages and ErrorInfo quota metadata values of e.
func quotaEvidence(e *googleapi.Error) []string {
	evidence := []string{strings.ToLower(e.Message)}
	for _, item := range e.Errors {
		evidence = append(evidence, strings.ToLower(item.Message))
	}
	for _, detail := range e.Details {
		m, ok := detail.(map[string]interface{})
		if !ok {
			continue
		}
		metadata, ok := m["metadata"].(map[string]interface{})
		if !ok {
			continue
		}
		for _, key := range quotaMetadataKeys {
			if v, ok := metadata[key].(string); ok {
				evidence = append(evidence, strings.ToLower(v))
			}
		}
	}
	return evidence
}

func containsAny(values []string, markers []string) bool {
	for _, v := range values {
		for _, marker := range markers {
			if strings.Contains(v, marker) {
				return true
			}
		}
	}
	return false
}

// wrapGoogleApiErrorWithRateLimitInfo follows the baton-sdk pattern for WrapErrorsWithRateLimitInfo
// but adapted for googleapi.Error instead of http.Response.
func wrapGoogleApiErrorWithRateLimitInfo(preferredCode codes.Code, contextMsg string, e *googleapi.Error, errs ...error) error {
	return wrapGoogleApiErrorWithRateLimitInfoDetail(preferredCode, contextMsg, e, nil, errs...)
}

// wrapGoogleApiErrorWithRateLimitInfoDetail is wrapGoogleApiErrorWithRateLimitInfo
// with an optional override for the RateLimitDescription normally derived
// from ratelimit.ExtractRateLimitData, which only populates one for e.Code
// == 429.
func wrapGoogleApiErrorWithRateLimitInfoDetail(preferredCode codes.Code, contextMsg string, e *googleapi.Error, override *v2.RateLimitDescription, errs ...error) error {
	msg := e.Message
	if msg == "" {
		msg = fmt.Sprintf("status code: %d", e.Code)
	}

	// Prepend context message to preserve it in the gRPC status
	// This is the ONLY place we should add context, to ensure the gRPC status is preserved
	if contextMsg != "" {
		msg = contextMsg + ": " + msg
	}

	st := status.New(preferredCode, msg)

	description := override
	if description == nil {
		if d, err := ratelimit.ExtractRateLimitData(e.Code, &e.Header); err == nil {
			description = d
		}
	}
	if description != nil {
		st, _ = st.WithDetails(description)
	}

	if len(errs) == 0 {
		return st.Err()
	}

	allErrs := append([]error{st.Err()}, errs...)
	return errors.Join(allErrs...)
}

// throttled403RateLimitDescription synthesizes a RateLimitDescription for a
// reclassified 403 throttle, using the quota's window as the wait hint.
func throttled403RateLimitDescription(window time.Duration) *v2.RateLimitDescription {
	return v2.RateLimitDescription_builder{
		Status:    v2.RateLimitDescription_STATUS_OVERLIMIT,
		Limit:     1,
		Remaining: 0,
		ResetAt:   timestamppb.New(time.Now().Add(window)),
	}.Build()
}

package connector

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	googlecredentialguard "github.com/conductorone/google-credential-guard"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func testPrivateKey(t *testing.T) string {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("failed to generate private key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("failed to marshal private key: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func testCredentials(t *testing.T) []byte {
	t.Helper()

	creds := map[string]string{
		"type":                        "service_account",
		"project_id":                  "test-project",
		"private_key_id":              "test-key",
		"client_email":                "svc@test-project.iam.gserviceaccount.com",
		"private_key":                 testPrivateKey(t),
		"client_id":                   "123456789012345678901",
		"auth_uri":                    "https://accounts.google.com/o/oauth2/auth",
		"auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
		"client_x509_cert_url":        "https://www.googleapis.com/robot/v1/metadata/x509/test",
		"universe_domain":             "googleapis.com",
		"token_uri":                   googlecredentialguard.TokenURL,
	}
	rv, err := json.Marshal(creds)
	if err != nil {
		t.Fatalf("failed to marshal credentials: %v", err)
	}
	return rv
}

type tokenRedirectTransport struct {
	target *url.URL
	base   http.RoundTripper
}

func (tr tokenRedirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.String() != googlecredentialguard.TokenURL {
		return nil, fmt.Errorf("unexpected token endpoint: %s", req.URL)
	}
	copyReq := req.Clone(req.Context())
	target := *tr.target
	copyReq.URL = &target
	copyReq.Host = target.Host
	return tr.base.RoundTrip(copyReq)
}

func useTestTokenServer(t *testing.T, server *httptest.Server) {
	t.Helper()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := newGoogleHTTPClient
	newGoogleHTTPClient = func(ctx context.Context, options ...uhttp.Option) (*http.Client, error) {
		return &http.Client{Transport: tokenRedirectTransport{target: target, base: server.Client().Transport}}, nil
	}
	t.Cleanup(func() { newGoogleHTTPClient = previous })
}

func newTokenStatusServer(status int) (*httptest.Server, *int) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":"internal_failure","error_description":"test token failure"}`))
	}))
	return server, &calls
}

func TestResourceSyncersReturnFailingSyncersForNonAuthorizationInitError(t *testing.T) {
	tokenServer, calls := newTokenStatusServer(http.StatusServiceUnavailable)
	defer tokenServer.Close()
	useTestTokenServer(t, tokenServer)

	c := &GoogleWorkspace{
		customerID:         "customer",
		administratorEmail: "admin@example.com",
		credentials:        testCredentials(t),
		serviceCache:       map[string]any{},
	}

	syncers := c.ResourceSyncers(context.Background())
	if len(syncers) != 4 {
		t.Fatalf("expected failing syncers for all resource types, got %d", len(syncers))
	}

	var groupSyncer *failedResourceSyncer
	for _, syncer := range syncers {
		if syncer.ResourceType(context.Background()).GetId() == resourceTypeGroup.Id {
			var ok bool
			groupSyncer, ok = syncer.(*failedResourceSyncer)
			if !ok {
				t.Fatalf("expected group syncer to be failedResourceSyncer, got %T", syncer)
			}
			break
		}
	}
	if groupSyncer == nil {
		t.Fatalf("expected group resource type to be registered with a failing syncer")
	}

	_, _, err := groupSyncer.List(context.Background(), nil, rs.SyncOpAttrs{})
	if err == nil {
		t.Fatalf("expected group List to return client init error")
	}
	if !strings.Contains(err.Error(), "failed to initialize domain service") {
		t.Fatalf("expected init error to identify failed service, got %q", err.Error())
	}
	if *calls != 1 {
		t.Fatalf("expected one token request before aborting, got %d", *calls)
	}
}

func TestGetClientDoesNotCacheNonAuthorizationInitError(t *testing.T) {
	tokenServer, calls := newTokenStatusServer(http.StatusServiceUnavailable)
	defer tokenServer.Close()
	useTestTokenServer(t, tokenServer)

	c := &GoogleWorkspace{
		customerID:         "customer",
		administratorEmail: "admin@example.com",
		credentials:        testCredentials(t),
		serviceCache:       map[string]any{},
	}

	if _, err := c.getClient(context.Background()); err == nil {
		t.Fatalf("expected first getClient to fail")
	}
	if _, err := c.getClient(context.Background()); err == nil {
		t.Fatalf("expected second getClient to fail")
	}
	if *calls != 2 {
		t.Fatalf("expected failed init to be retried, got %d token requests", *calls)
	}
}

func TestGetClientAllowsAuthorizationInitErrors(t *testing.T) {
	tokenServer, _ := newTokenStatusServer(http.StatusUnauthorized)
	defer tokenServer.Close()
	useTestTokenServer(t, tokenServer)

	c := &GoogleWorkspace{
		customerID:         "customer",
		administratorEmail: "admin@example.com",
		credentials:        testCredentials(t),
		serviceCache:       map[string]any{},
	}

	client, err := c.getClient(context.Background())
	if err != nil {
		t.Fatalf("expected authorization errors to be non-fatal, got %v", err)
	}
	if client.GroupService != nil || client.GroupMemberService != nil {
		t.Fatalf("expected unauthorized group services to remain nil")
	}

	syncers := c.ResourceSyncers(context.Background())
	if len(syncers) != 0 {
		t.Fatalf("expected no syncers for missing scopes, got %d", len(syncers))
	}
}

// TestGetClientLogsSkippedServicesAtDebugLevel guards that a missing-scope
// service is surfaced via a categorized Debug-level summary (resource types
// absent from sync vs. degraded provisioning/actions/enrichment - see
// syncGatingPurposes).
func TestGetClientLogsSkippedServicesAtDebugLevel(t *testing.T) {
	tokenServer, _ := newTokenStatusServer(http.StatusUnauthorized)
	defer tokenServer.Close()
	useTestTokenServer(t, tokenServer)

	c := &GoogleWorkspace{
		customerID:         "customer",
		administratorEmail: "admin@example.com",
		credentials:        testCredentials(t),
		serviceCache:       map[string]any{},
	}

	core, logs := observer.New(zapcore.DebugLevel)
	ctx := ctxzap.ToContext(context.Background(), zap.New(core))

	if _, err := c.getClient(ctx); err != nil {
		t.Fatalf("expected authorization errors to be non-fatal, got %v", err)
	}

	// Every token request fails in this test, so both categories fire:
	// at least one sync-gating service (e.g. "user resource synchronization")
	// and at least one provisioning/action/enrichment-only service (e.g.
	// "user resource provisioning").
	missingRTEntries := logs.FilterMessageSnippet("resource types will be entirely absent from sync").All()
	if len(missingRTEntries) != 1 {
		t.Fatalf("expected exactly one Debug-level missing-resource-types summary, got %d entries: %+v", len(missingRTEntries), logs.All())
	}
	if missingRTEntries[0].Level != zapcore.DebugLevel {
		t.Fatalf("expected the summary to be logged at Debug level, got %v", missingRTEntries[0].Level)
	}
	missingRT, ok := missingRTEntries[0].ContextMap()["missing_resource_types"].([]interface{})
	if !ok || len(missingRT) == 0 {
		t.Fatalf("expected a non-empty missing_resource_types field, got %+v", missingRTEntries[0].ContextMap())
	}

	degradedEntries := logs.FilterMessageSnippet("provisioning operations, actions, or optional sync enrichment").All()
	if len(degradedEntries) != 1 {
		t.Fatalf("expected exactly one Debug-level degraded-features summary, got %d entries: %+v", len(degradedEntries), logs.All())
	}
	degraded, ok := degradedEntries[0].ContextMap()["degraded_features"].([]interface{})
	if !ok || len(degraded) == 0 {
		t.Fatalf("expected a non-empty degraded_features field, got %+v", degradedEntries[0].ContextMap())
	}
}

// TestGetClientLogsScopedRoleTypesAsFailingNotAbsent guards that, with use-scoped-roles, a
// missing org unit scope is summarized as failing the sync: roleAssignmentSyncers returns
// failing syncers for the role assignment types instead of leaving them out.
func TestGetClientLogsScopedRoleTypesAsFailingNotAbsent(t *testing.T) {
	tokenServer, _ := newTokenStatusServer(http.StatusUnauthorized)
	defer tokenServer.Close()
	useTestTokenServer(t, tokenServer)

	c := &GoogleWorkspace{
		customerID:         "customer",
		administratorEmail: "admin@example.com",
		credentials:        testCredentials(t),
		serviceCache:       map[string]any{},
		useScopedRoles:     true,
	}

	core, logs := observer.New(zapcore.DebugLevel)
	ctx := ctxzap.ToContext(context.Background(), zap.New(core))
	if _, err := c.getClient(ctx); err != nil {
		t.Fatalf("expected authorization errors to be non-fatal, got %v", err)
	}

	failing := logs.FilterMessageSnippet("resource types will fail sync").All()
	if len(failing) != 1 {
		t.Fatalf("expected exactly one failing-resource-types summary, got %d entries: %+v", len(failing), logs.All())
	}
	got, _ := failing[0].ContextMap()["failing_resource_types"].([]interface{})
	if len(got) != 1 || got[0] != "role assignment synchronization" {
		t.Fatalf("expected failing_resource_types to be [role assignment synchronization], got %+v", failing[0].ContextMap())
	}

	for _, e := range logs.FilterMessageSnippet("resource types will be entirely absent from sync").All() {
		missing, _ := e.ContextMap()["missing_resource_types"].([]interface{})
		for _, m := range missing {
			if m == "role assignment synchronization" {
				t.Fatalf("role assignment synchronization must not be reported as absent: %+v", e.ContextMap())
			}
		}
	}
}

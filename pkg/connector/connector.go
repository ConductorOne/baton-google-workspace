package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"time"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/actions"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/cli"
	"github.com/conductorone/baton-sdk/pkg/connectorbuilder"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	googlecredentialguard "github.com/conductorone/google-credential-guard"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"golang.org/x/oauth2"
	datatransferAdmin "google.golang.org/api/admin/datatransfer/v1"
	directoryAdmin "google.golang.org/api/admin/directory/v1"
	reportsAdmin "google.golang.org/api/admin/reports/v1"
	cloudidentity "google.golang.org/api/cloudidentity/v1"
	groupssettings "google.golang.org/api/groupssettings/v1"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
	cfg "github.com/conductorone/baton-google-workspace/pkg/config"
)

// placeholderUserEmail is the example value shown for the email field on the
// account-creation schema (extracted to satisfy goconst).
const placeholderUserEmail = "user@example.com"

type Config struct {
	CustomerID         string
	AdministratorEmail string
	Domain             string
	// Credentials is a service account JSON key. Ignored when WorkloadIdentity is set.
	Credentials []byte
	// WorkloadIdentity authenticates without a stored key. When set, Credentials is not used.
	WorkloadIdentity *WorkloadIdentityConfig
	// UseScopedRoles syncs admin roles as scope bindings (organization, org unit and
	// role assignment resources) in place of each role's member entitlement.
	UseScopedRoles bool
}

type GoogleWorkspace struct {
	customerID         string
	domain             string
	administratorEmail string
	credentials        []byte
	workloadIdentity   *workloadIdentity // set instead of credentials on the workload identity auth method
	useScopedRoles     bool
	mtx                sync.Mutex
	serviceCache       map[string]any

	reportService *reportsAdmin.Service

	// client is lazily initialised on first use via getClient().
	clientMtx sync.Mutex
	client    *gwclient.GoogleWorkspaceClient

	// resolvedCustomerID is looked up on first use via getResolvedCustomerID().
	resolvedCustomerIDMtx sync.Mutex
	resolvedCustomerID    string
}

type newService[T any] func(ctx context.Context, opts ...option.ClientOption) (*T, error)

// newGoogleHTTPClient is replaceable by package tests so they can route the
// pinned Google token endpoint to a local HTTP server.
var newGoogleHTTPClient = uhttp.NewClient

// isScopeUnauthorized reports whether an OAuth token-fetch error means the requested
// scope is not authorized for this service account, so the dependent service should be
// treated as unavailable rather than aborting the sync.
//
// Google returns two distinct shapes for an unauthorized scope:
//   - 401 Unauthorized for a service account that is not configured for domain-wide delegation.
//   - 403 Forbidden with error "access_denied" / "Requested client not authorized." when the
//     client is delegated but the specific scope has not been granted in the Admin console.
//
// Both must classify as authorization errors; only matching 401 turned a missing optional
// scope (e.g. admin.directory.rolemanagement, used only for role provisioning) into a fatal
// sync failure once service init became non-tolerant.
//
// The two-legged JWT flow (golang.org/x/oauth2/jwt) builds the RetrieveError with only
// Response and Body set — unlike the standard token exchange, it never parses the body into
// RetrieveError.ErrorCode. So the RFC 6749 'error' code must be read from Body here.
func isScopeUnauthorized(oe *oauth2.RetrieveError) bool {
	if oe.Response == nil {
		return false
	}
	switch oe.Response.StatusCode {
	case http.StatusUnauthorized:
		return true
	case http.StatusForbidden:
		return oauthErrorCode(oe) == "access_denied"
	default:
		return false
	}
}

// oauthErrorCode returns the RFC 6749 'error' code for a token-fetch failure, preferring the
// pre-parsed RetrieveError.ErrorCode and falling back to parsing the raw response Body (which is
// the only place the JWT flow records it).
func oauthErrorCode(oe *oauth2.RetrieveError) string {
	if oe.ErrorCode != "" {
		return oe.ErrorCode
	}
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(oe.Body, &body); err != nil {
		return ""
	}
	return body.Error
}

func newGWSAdminServiceForScopes[T any](ctx context.Context, credentials []byte, email string, newService newService[T], scopes ...string) (*T, error) {
	l := ctxzap.Extract(ctx)
	credential, err := googlecredentialguard.ParseServiceAccountJSON(credentials)
	if err != nil {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "invalid service-account credentials", err)
	}
	httpClient, err := newGoogleHTTPClient(ctx, uhttp.WithLogger(true, l))
	if err != nil {
		return nil, uhttp.WrapErrors(codes.Internal, "failed to create HTTP client", err)
	}

	config, err := credential.JWTConfig(scopes...)
	if err != nil {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "failed to parse JWT config from credentials", err)
	}
	config.Subject = email

	ctx = context.WithValue(ctx, oauth2.HTTPClient, httpClient)
	return newGWSAdminServiceFromTokenSource(ctx, httpClient, config.TokenSource(ctx), newService)
}

// newGWSAdminServiceForWorkloadIdentity is newGWSAdminServiceForScopes for the
// workload identity auth method: the same delegated token for email, without
// a stored key.
func newGWSAdminServiceForWorkloadIdentity[T any](
	ctx context.Context,
	wi *workloadIdentity,
	email string,
	newService newService[T],
	scopes ...string,
) (*T, error) {
	l := ctxzap.Extract(ctx)
	httpClient, err := newGoogleHTTPClient(ctx, uhttp.WithLogger(true, l))
	if err != nil {
		return nil, uhttp.WrapErrors(codes.Internal, "failed to create HTTP client", err)
	}

	ctx = context.WithValue(ctx, oauth2.HTTPClient, httpClient)
	tokenSrc, err := wi.tokenSource(ctx, httpClient, email, scopes...)
	if err != nil {
		return nil, err
	}
	return newGWSAdminServiceFromTokenSource(ctx, httpClient, tokenSrc, newService)
}

// newGWSAdminService returns the admin service for scopes with whichever
// credential the connector was configured with.
func newGWSAdminService[T any](ctx context.Context, c *GoogleWorkspace, newService newService[T], scopes ...string) (*T, error) {
	if c.workloadIdentity != nil {
		return newGWSAdminServiceForWorkloadIdentity(ctx, c.workloadIdentity, c.administratorEmail, newService, scopes...)
	}
	return newGWSAdminServiceForScopes(ctx, c.credentials, c.administratorEmail, newService, scopes...)
}

// newGWSAdminServiceFromTokenSource fetches the first token, so a scope the
// admin console has not granted is found here, and builds the service on it.
func newGWSAdminServiceFromTokenSource[T any](
	ctx context.Context,
	httpClient *http.Client,
	tokenSrc oauth2.TokenSource,
	newService newService[T],
) (*T, error) {
	l := ctxzap.Extract(ctx)
	token, err := tokenSrc.Token()
	if err != nil {
		l.Debug("google-workspace: failed fetching token", zap.Error(err))
		// A workload identity failure affects every scope. Check it first: it can
		// wrap an *oauth2.RetrieveError that would otherwise read as a missing scope.
		var wie *workloadIdentityError
		if errors.As(err, &wie) {
			return nil, err
		}
		var oe *oauth2.RetrieveError
		if errors.As(err, &oe) && isScopeUnauthorized(oe) {
			return nil, &GoogleWorkspaceOAuthUnauthorizedError{o: oe}
		}
		return nil, err
	}

	httpClient = &http.Client{
		Timeout: 30 * time.Second,
		Transport: &oauth2.Transport{
			Base:   httpClient.Transport,
			Source: oauth2.ReuseTokenSource(token, tokenSrc),
		},
	}
	srv, err := newService(ctx, option.WithHTTPClient(httpClient))
	if err != nil {
		return nil, uhttp.WrapErrors(codes.Internal, "failed to create service", err)
	}
	return srv, nil
}

func (c *GoogleWorkspace) getReportService(ctx context.Context) (*reportsAdmin.Service, error) {
	if c.reportService != nil {
		return c.reportService, nil
	}
	srv, err := newGWSAdminService(ctx, c, reportsAdmin.NewService, reportsAdmin.AdminReportsAuditReadonlyScope)
	if err != nil {
		return nil, fmt.Errorf("failed to create report service: %w", err)
	}
	c.reportService = srv
	return srv, nil
}

func (c *GoogleWorkspace) getDirectoryService(ctx context.Context, scope string) (*directoryAdmin.Service, error) {
	return getService(ctx, c, scope, directoryAdmin.NewService)
}

func (c *GoogleWorkspace) getGroupsSettingsService(ctx context.Context) (*groupssettings.Service, error) {
	const groupsSettingsScope = "https://www.googleapis.com/auth/apps.groups.settings"
	return getService(ctx, c, groupsSettingsScope, groupssettings.NewService)
}

func (c *GoogleWorkspace) getDataTransferService(ctx context.Context, scope string) (*datatransferAdmin.Service, error) {
	return getService(ctx, c, scope, datatransferAdmin.NewService)
}

// New creates a new Google Workspace connector with the V2 interface.
func New(ctx context.Context, config *cfg.GoogleWorkspace, opts *cli.ConnectorOpts) (connectorbuilder.ConnectorBuilderV2, []connectorbuilder.Opt, error) {
	// The auth method decides the credential, never which fields happen to be
	// set: an empty or unknown method is the default service account key group,
	// as it is for the SDK's own validation.
	if opts != nil && opts.SelectedAuthMethod == cfg.WorkloadIdentityC1AuthMethod {
		connector, err := NewConnector(ctx, Config{
			CustomerID:         config.CustomerId,
			AdministratorEmail: config.AdministratorEmail,
			Domain:             config.Domain,
			UseScopedRoles:     config.UseScopedRoles,
			WorkloadIdentity: &WorkloadIdentityConfig{
				SubjectTokenSource:  opts.TokenSource,
				Provider:            config.WorkloadIdentityProvider,
				ServiceAccountEmail: config.ServiceAccountEmail,
			},
		})
		if err != nil {
			return nil, nil, err
		}
		return connector, []connectorbuilder.Opt{}, nil
	}

	var credentialBytes []byte
	switch {
	case config.CredentialsJson != "":
		credentialBytes = []byte(config.CredentialsJson)
	case len(config.CredentialsJsonFilePath) > 0:
		credentialBytes = config.CredentialsJsonFilePath
	default:
		return nil, nil, fmt.Errorf("credentials-json or credentials-json-file-path is required")
	}

	connector, err := NewConnector(ctx, Config{
		CustomerID:         config.CustomerId,
		AdministratorEmail: config.AdministratorEmail,
		Domain:             config.Domain,
		Credentials:        credentialBytes,
		UseScopedRoles:     config.UseScopedRoles,
	})
	if err != nil {
		return nil, nil, err
	}

	return connector, []connectorbuilder.Opt{}, nil
}

// NewConnector creates a new Google Workspace connector instance (internal constructor).
func NewConnector(ctx context.Context, config Config) (*GoogleWorkspace, error) {
	if config.WorkloadIdentity != nil {
		wi, err := newWorkloadIdentity(config.WorkloadIdentity)
		if err != nil {
			return nil, uhttp.WrapErrors(codes.InvalidArgument, "invalid workload identity configuration", err)
		}
		return &GoogleWorkspace{
			customerID:         config.CustomerID,
			administratorEmail: config.AdministratorEmail,
			workloadIdentity:   wi,
			serviceCache:       map[string]any{},
			domain:             config.Domain,
			useScopedRoles:     config.UseScopedRoles,
		}, nil
	}

	credential, err := googlecredentialguard.ParseServiceAccountJSON(config.Credentials)
	if err != nil {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "invalid service-account credentials", err)
	}
	rv := &GoogleWorkspace{
		customerID:         config.CustomerID,
		administratorEmail: config.AdministratorEmail,
		credentials:        credential.CanonicalJSON(),
		serviceCache:       map[string]any{},
		domain:             config.Domain,
		useScopedRoles:     config.UseScopedRoles,
	}
	return rv, nil
}

func (c *GoogleWorkspace) Metadata(ctx context.Context) (*v2.ConnectorMetadata, error) {
	_, err := c.Validate(ctx)
	if err != nil {
		return nil, err
	}

	domainService, err := c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryDomainReadonlyScope)
	if err != nil {
		return nil, c.requiredScopeError(err, directoryAdmin.AdminDirectoryDomainReadonlyScope)
	}
	client := &gwclient.GoogleWorkspaceClient{DomainService: domainService}

	resp, err := client.ListDomains(ctx, c.customerID)
	if err != nil {
		return nil, err
	}

	var primaryDomain string
	for _, d := range resp.Domains {
		if d.IsPrimary {
			primaryDomain = d.DomainName
			break
		}
	}

	var annos annotations.Annotations
	annos.Update(&v2.ExternalLink{
		Url: primaryDomain,
	})

	return &v2.ConnectorMetadata{
		DisplayName: googleWorkspaceAppDisplayName,
		Annotations: annos,
		AccountCreationSchema: &v2.ConnectorAccountCreationSchema{
			FieldMap: map[string]*v2.ConnectorAccountCreationSchema_Field{
				"email": {
					DisplayName: "Email",
					Required:    true,
					Description: "Email address for the new user account. Must be unique within the domain.",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: placeholderUserEmail,
					Order:       1,
				},
				argGivenName: {
					DisplayName: "First Name",
					Required:    true,
					Description: "User's first name.",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: "John",
					Order:       2,
				},
				argFamilyName: {
					DisplayName: "Last Name",
					Required:    true,
					Description: "User's last name.",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: "Doe",
					Order:       3,
				},
				"changePasswordAtNextLogin": {
					DisplayName: "Change Password at Next Login",
					Required:    false,
					Description: "If true, the user will be required to change their password at next login. A random password is always generated.",
					Field: &v2.ConnectorAccountCreationSchema_Field_BoolField{
						BoolField: &v2.ConnectorAccountCreationSchema_BoolField{},
					},
					Placeholder: "false",
					Order:       4,
				},
			},
		},
	}, nil
}

func (c *GoogleWorkspace) Validate(ctx context.Context) (annotations.Annotations, error) {
	domainService, err := c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryDomainReadonlyScope)
	if err != nil {
		return nil, c.requiredScopeError(err, directoryAdmin.AdminDirectoryDomainReadonlyScope)
	}
	client := &gwclient.GoogleWorkspaceClient{DomainService: domainService}

	resp, err := client.ListDomains(ctx, c.customerID)
	if err != nil {
		return nil, err
	}
	domains := make([]string, 0, len(resp.Domains))
	for _, d := range resp.Domains {
		domains = append(domains, d.DomainName)
	}

	if c.domain != "" {
		for _, d := range domains {
			if strings.EqualFold(c.domain, d) {
				return nil, nil
			}
		}
		return nil, fmt.Errorf("domain '%s' is not a valid domain for customer '%s'", c.domain, c.customerID)
	}

	return nil, nil
}

func (c *GoogleWorkspace) Asset(ctx context.Context, asset *v2.AssetRef) (string, io.ReadCloser, error) {
	return "", nil, nil
}

// requiredScopeError reports a refused token for a scope the connector cannot
// run without. getService returns it as a bare authorization error so a
// syncer can skip an optional scope. For a required scope, unauthorized_client
// or access_denied means the service account's domain-wide delegation is
// missing or does not grant the scope (Google answers both the same way, so
// the message names both). Any other refusal, such as invalid_client for a
// deleted key or a disabled service account, is about the credential itself.
func (c *GoogleWorkspace) requiredScopeError(err error, scope string) error {
	var ae *GoogleWorkspaceOAuthUnauthorizedError
	if !errors.As(err, &ae) {
		return err
	}
	switch oauthErrorCode(ae.o) {
	case "unauthorized_client", "access_denied":
		return errors.Join(
			status.Error(codes.PermissionDenied, fmt.Sprintf("baton-google-workspace: the service account could not act as %s: "+
				"check its domain-wide delegation in the Google Admin console, and that it grants %s", c.administratorEmail, scope)),
			err,
		)
	default:
		return errors.Join(
			status.Error(codes.Unauthenticated, "baton-google-workspace: Google rejected the service account's token request"),
			err,
		)
	}
}

// isAuthorizationError returns true if the error is an authorization error that can be safely ignored
// when initializing resource syncers. Non-authorization errors (network, context cancellation, etc.)
// should be logged with more detail as they indicate real problems.
func isAuthorizationError(err error) bool {
	var ae *GoogleWorkspaceOAuthUnauthorizedError
	return errors.As(err, &ae)
}

// recordServiceInit records an error that occurred while initializing a service for resource syncers.
// Authorization errors are logged at debug level as they are expected when scopes are not available.
// Other errors (network, context cancellation, etc.) are fatal so the sync cannot persist a partial c1z.
// skipped, when non-nil, collects the purpose of each skipped service so
// newClient can log one categorized Debug-level summary after wiring completes.
func recordServiceInit(l *zap.Logger, err error, scope, purpose string, skipped *[]string) error {
	if err == nil {
		return nil
	}
	if isAuthorizationError(err) {
		l.Debug("google-workspace: service not available due to missing authorization scope",
			zap.String("scope", scope),
			zap.Error(err))
		if skipped != nil {
			*skipped = append(*skipped, purpose)
		}
		return nil
	}

	l.Error("google-workspace: failed to initialize service for resource syncer",
		zap.String("scope", scope),
		zap.String("purpose", purpose),
		zap.Error(err))
	return fmt.Errorf("google-workspace: failed to initialize %s (scope %s): %w", purpose, scope, err)
}

func (c *GoogleWorkspace) newClient(ctx context.Context) (*gwclient.GoogleWorkspaceClient, error) {
	l := ctxzap.Extract(ctx)
	client := &gwclient.GoogleWorkspaceClient{}

	var err error
	var skippedServices []string

	client.DomainService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryDomainReadonlyScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryDomainReadonlyScope, "domain service", &skippedServices); err != nil {
		return nil, err
	}

	client.RoleService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryRolemanagementReadonlyScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryRolemanagementReadonlyScope, "role resource synchronization", &skippedServices); err != nil {
		return nil, err
	}
	client.RoleProvisioningService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryRolemanagementScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryRolemanagementScope, "role resource provisioning", &skippedServices); err != nil {
		return nil, err
	}

	if c.useScopedRoles {
		// Requested only with use-scoped-roles, so other configurations need no new scope.
		client.OrgUnitService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryOrgunitReadonlyScope)
		if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryOrgunitReadonlyScope, "role assignment synchronization", &skippedServices); err != nil {
			return nil, err
		}
	}

	client.UserService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryUserReadonlyScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryUserReadonlyScope, "user resource synchronization", &skippedServices); err != nil {
		return nil, err
	}
	client.UserProvisioningService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryUserScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryUserScope, "user resource provisioning", &skippedServices); err != nil {
		return nil, err
	}
	client.UserSecurityService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryUserSecurityScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryUserSecurityScope, "user security operations", &skippedServices); err != nil {
		return nil, err
	}

	client.GroupService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryGroupReadonlyScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryGroupReadonlyScope, "group resource synchronization", &skippedServices); err != nil {
		return nil, err
	}
	client.GroupMemberService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryGroupMemberReadonlyScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryGroupMemberReadonlyScope, "group membership synchronization", &skippedServices); err != nil {
		return nil, err
	}
	client.GroupMemberProvisioningService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryGroupMemberScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryGroupMemberScope, "group membership provisioning", &skippedServices); err != nil {
		return nil, err
	}
	client.GroupProvisioningService, err = c.getDirectoryService(ctx, directoryAdmin.AdminDirectoryGroupScope)
	if err := recordServiceInit(l, err, directoryAdmin.AdminDirectoryGroupScope, "group resource provisioning", &skippedServices); err != nil {
		return nil, err
	}
	client.GroupsSettingsService, err = c.getGroupsSettingsService(ctx)
	if err := recordServiceInit(l, err, "https://www.googleapis.com/auth/apps.groups.settings", "group settings", &skippedServices); err != nil {
		return nil, err
	}

	client.DataTransferService, err = c.getDataTransferService(ctx, datatransferAdmin.AdminDatatransferScope)
	if err := recordServiceInit(l, err, datatransferAdmin.AdminDatatransferScope, "data transfer service", &skippedServices); err != nil {
		return nil, err
	}

	client.ReportService, err = c.getReportService(ctx)
	if err := recordServiceInit(l, err, reportsAdmin.AdminReportsAuditReadonlyScope, "report service", &skippedServices); err != nil {
		return nil, err
	}

	client.CloudIdentityService, err = getService(ctx, c, cloudidentity.CloudIdentityInboundssoReadonlyScope, cloudidentity.NewService)
	if err := recordServiceInit(l, err, cloudidentity.CloudIdentityInboundssoReadonlyScope, "SAML/OIDC app discovery", &skippedServices); err != nil {
		return nil, err
	}

	// One categorized Debug-level summary, in addition to the per-service
	// Debug log above: a missing resource-type syncer (a whole resource type
	// absent from sync) is a different operator problem than a missing
	// provisioning/action/enrichment scope.
	if len(skippedServices) > 0 {
		var missingResourceTypes, failingResourceTypes, degradedOther []string
		for _, purpose := range skippedServices {
			switch {
			case syncGatingPurposes[purpose]:
				missingResourceTypes = append(missingResourceTypes, purpose)
			case syncFailingPurposes[purpose]:
				failingResourceTypes = append(failingResourceTypes, purpose)
			default:
				degradedOther = append(degradedOther, purpose)
			}
		}
		if len(missingResourceTypes) > 0 {
			l.Debug("google-workspace: some resource types will be entirely absent from sync due to a missing OAuth scope",
				zap.Strings("missing_resource_types", missingResourceTypes))
		}
		if len(failingResourceTypes) > 0 {
			l.Debug("google-workspace: some resource types will fail sync due to a missing OAuth scope",
				zap.Strings("failing_resource_types", failingResourceTypes))
		}
		if len(degradedOther) > 0 {
			l.Debug("google-workspace: some provisioning operations, actions, or optional sync enrichment are unavailable due to a missing OAuth scope",
				zap.Strings("degraded_features", degradedOther))
		}
	}

	return client, nil
}

// runtimeOAuthScopes lists every OAuth scope newClient above actually
// requests; checked by TestBatonCapabilitiesDeclareEveryRuntimeScope against
// baton_capabilities.json. Update whenever a getXxxService call above is
// added, removed, or changes scope.
var runtimeOAuthScopes = []string{
	directoryAdmin.AdminDirectoryDomainReadonlyScope,
	directoryAdmin.AdminDirectoryRolemanagementReadonlyScope,
	directoryAdmin.AdminDirectoryRolemanagementScope,
	directoryAdmin.AdminDirectoryOrgunitReadonlyScope, // only with use-scoped-roles
	directoryAdmin.AdminDirectoryUserReadonlyScope,
	directoryAdmin.AdminDirectoryUserScope,
	directoryAdmin.AdminDirectoryUserSecurityScope,
	directoryAdmin.AdminDirectoryGroupReadonlyScope,
	directoryAdmin.AdminDirectoryGroupMemberReadonlyScope,
	directoryAdmin.AdminDirectoryGroupMemberScope,
	directoryAdmin.AdminDirectoryGroupScope,
	"https://www.googleapis.com/auth/apps.groups.settings", // groupsSettingsScope, getGroupsSettingsService above
	datatransferAdmin.AdminDatatransferScope,
	reportsAdmin.AdminReportsAuditReadonlyScope,
	cloudidentity.CloudIdentityInboundssoReadonlyScope,
}

// subsumedByBroaderScope maps a runtime readonly scope to the broader write
// scope that already covers it in baton_capabilities.json. Anything not
// listed here must be declared under its own exact permission string.
var subsumedByBroaderScope = map[string]string{
	directoryAdmin.AdminDirectoryUserReadonlyScope:           "admin.directory.user",
	directoryAdmin.AdminDirectoryGroupReadonlyScope:          "admin.directory.group",
	directoryAdmin.AdminDirectoryGroupMemberReadonlyScope:    "admin.directory.group.member",
	directoryAdmin.AdminDirectoryRolemanagementReadonlyScope: "admin.directory.rolemanagement",
}

// syncFailingPurposes are recordServiceInit purposes whose resource types fail the sync when
// their service is missing, instead of being left out: with use-scoped-roles, leaving the
// role assignment types out would read as every role assignment being removed.
var syncFailingPurposes = map[string]bool{
	"role assignment synchronization": true,
}

// syncGatingPurposes are recordServiceInit purposes whose service gates
// whether a resource type is registered at all, vs. every other purpose
// (provisioning/actions/enrichment), which fails per-invocation instead.
var syncGatingPurposes = map[string]bool{
	"role resource synchronization":    true,
	"user resource synchronization":    true,
	"group resource synchronization":   true,
	"group membership synchronization": true,
	"user security operations":         true,
	"report service":                   true,
}

func (c *GoogleWorkspace) ResourceSyncers(ctx context.Context) []connectorbuilder.ResourceSyncerV2 {
	client, err := c.getClient(ctx)
	if err != nil {
		return failedResourceSyncers(err)
	}
	rs := []connectorbuilder.ResourceSyncerV2{}

	if client.RoleService != nil {
		rs = append(rs, roleBuilder(client, c.customerID, c.useScopedRoles))
	}

	if c.useScopedRoles {
		rs = append(rs, c.roleAssignmentSyncers(client)...)
	}

	if client.UserService != nil {
		rs = append(rs, userBuilder(client, c.customerID, c.domain))
	}

	if client.GroupService != nil && client.GroupMemberService != nil {
		rs = append(rs, groupBuilder(client, c.customerID, c.domain))
	}

	if client.UserService != nil && client.UserSecurityService != nil && client.ReportService != nil {
		rs = append(rs, newApplicationResource(client, c.customerID, c.domain))
	}

	return rs
}

// roleAssignmentSyncers returns the organization, org unit and role assignment syncers. Roles carry
// no grants of their own with use-scoped-roles, so a missing scope fails these syncers rather
// than leaving them out: an absent type would read as every role assignment being removed.
func (c *GoogleWorkspace) roleAssignmentSyncers(client *gwclient.GoogleWorkspaceClient) []connectorbuilder.ResourceSyncerV2 {
	var missing []string
	if client.RoleService == nil {
		missing = append(missing, directoryAdmin.AdminDirectoryRolemanagementReadonlyScope)
	}
	if client.OrgUnitService == nil {
		missing = append(missing, directoryAdmin.AdminDirectoryOrgunitReadonlyScope)
	}
	if client.UserService == nil {
		missing = append(missing, directoryAdmin.AdminDirectoryUserReadonlyScope)
	}
	if len(missing) > 0 {
		err := uhttp.WrapErrors(codes.PermissionDenied, fmt.Sprintf(
			"google-workspace: use-scoped-roles needs these scopes in the domain-wide delegation of %s: %s",
			c.administratorEmail, strings.Join(missing, ", ")))
		return []connectorbuilder.ResourceSyncerV2{
			&failedResourceSyncer{resourceType: resourceTypeOrganization, err: err},
			&failedResourceSyncer{resourceType: resourceTypeOrgUnit, err: err},
			&failedResourceSyncer{resourceType: resourceTypeRoleAssignment, err: err},
		}
	}
	return []connectorbuilder.ResourceSyncerV2{
		newOrganizationBuilder(c.getResolvedCustomerID),
		newOrgUnitBuilder(client, c.customerID, c.getResolvedCustomerID),
		newRoleAssignmentBuilder(client, c.customerID, c.getResolvedCustomerID),
	}
}

type failedResourceSyncer struct {
	resourceType *v2.ResourceType
	err          error
}

func failedResourceSyncers(err error) []connectorbuilder.ResourceSyncerV2 {
	return []connectorbuilder.ResourceSyncerV2{
		&failedResourceSyncer{resourceType: resourceTypeRole, err: err},
		&failedResourceSyncer{resourceType: resourceTypeUser, err: err},
		&failedResourceSyncer{resourceType: resourceTypeGroup, err: err},
		&failedResourceSyncer{resourceType: resourceTypeEnterpriseApplication, err: err},
	}
}

func (f *failedResourceSyncer) ResourceType(_ context.Context) *v2.ResourceType {
	return f.resourceType
}

func (f *failedResourceSyncer) List(_ context.Context, _ *v2.ResourceId, _ rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	return nil, nil, f.err
}

func (f *failedResourceSyncer) Entitlements(_ context.Context, _ *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	return nil, nil, f.err
}

func (f *failedResourceSyncer) Grants(_ context.Context, _ *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	return nil, nil, f.err
}

func getFromCache[T any](c *GoogleWorkspace, scope string) (*T, error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	service, ok := c.serviceCache[scope]
	if ok {
		if service, ok := service.(*T); ok {
			return service, nil
		}
		return nil, fmt.Errorf("cache entry for scope %s exists, but is not of type %s", scope, reflect.TypeOf(service))
	}
	return nil, nil
}

// getService will return an *admin.Service for the given scope, caching the result.
// If you request a 'readonly' scope and get a 401 fetching a token, getService will attempt 'upgrade'
// the scope (strip the 'readonly') and try again.
func getService[T any](ctx context.Context, c *GoogleWorkspace, scope string, newService newService[T]) (*T, error) {
	l := ctxzap.Extract(ctx)

	service, err := getFromCache[T](c, scope)
	if err != nil {
		return nil, fmt.Errorf("failed to get service from cache: %w", err)
	}
	if service != nil {
		return service, nil
	}

	upgradedScope, upgraded := upgradeScope(scope)
	if upgraded {
		service, err := getFromCache[T](c, upgradedScope)
		if err != nil {
			return nil, fmt.Errorf("failed to get upgraded service from cache: %w", err)
		}
		if service != nil {
			return service, nil
		}
	}

	service, err = newGWSAdminService(ctx, c, newService, scope)
	if err != nil {
		var ae *GoogleWorkspaceOAuthUnauthorizedError
		if errors.As(err, &ae) {
			upgradedScope, upgraded := upgradeScope(scope)
			if upgraded {
				l.Debug(
					"google-workspace: unauthorized, attempting scope upgrade",
					zap.Error(err),
					zap.String("scope", scope),
					zap.String("upgraded_scope", upgradedScope),
				)
				return getService(ctx, c, upgradedScope, newService)
			}
		}
		return nil, err
	}

	c.mtx.Lock()
	c.serviceCache[scope] = service
	c.mtx.Unlock()
	return service, nil
}

// upgradeScope strips '.readonly' from the given scope, if it exists.
func upgradeScope(scope string) (string, bool) {
	if strings.HasSuffix(scope, ".readonly") {
		return strings.TrimSuffix(scope, ".readonly"), true
	}
	return scope, false
}

// getClient returns the shared GoogleWorkspaceClient, initialising it once after a successful init.
// It is safe to call from multiple goroutines.
func (c *GoogleWorkspace) getClient(ctx context.Context) (*gwclient.GoogleWorkspaceClient, error) {
	c.clientMtx.Lock()
	defer c.clientMtx.Unlock()

	if c.client != nil {
		return c.client, nil
	}

	client, err := c.newClient(ctx)
	if err != nil {
		return nil, err
	}
	c.client = client
	return c.client, nil
}

// getResolvedCustomerID returns the immutable customer ID for the configured one, looking it up
// on first use. Only a successful lookup is kept, so a failed one is tried again on the next call.
// It is safe to call from multiple goroutines.
func (c *GoogleWorkspace) getResolvedCustomerID(ctx context.Context) (string, error) {
	c.resolvedCustomerIDMtx.Lock()
	defer c.resolvedCustomerIDMtx.Unlock()

	if c.resolvedCustomerID != "" {
		return c.resolvedCustomerID, nil
	}

	client, err := c.getClient(ctx)
	if err != nil {
		return "", err
	}
	id, err := client.GetCustomerID(ctx, c.customerID)
	if err != nil {
		return "", fmt.Errorf("google-workspace: failed to resolve customer ID: %w", err)
	}
	c.resolvedCustomerID = id
	return id, nil
}

func (c *GoogleWorkspace) EventFeeds(ctx context.Context) []connectorbuilder.EventFeed {
	client, err := c.getClient(ctx)
	if err != nil {
		return failedEventFeeds(err)
	}

	feeds := []connectorbuilder.EventFeed{
		newUsageEventFeed(client, c.customerID, c.domain),
		newAdminEventFeed(client),
	}

	if client.ReportService != nil {
		feeds = append(feeds, newSamlEventFeed(client, c.customerID, c.domain))
		feeds = append(feeds, newGoogleLoginEventFeed(client, c.customerID, c.domain))
	}

	return feeds
}

type failedEventFeed struct {
	metadata *v2.EventFeedMetadata
	err      error
}

func failedEventFeeds(err error) []connectorbuilder.EventFeed {
	return []connectorbuilder.EventFeed{
		&failedEventFeed{metadata: newUsageEventFeed(nil, "", "").EventFeedMetadata(context.Background()), err: err},
		&failedEventFeed{metadata: newAdminEventFeed(nil).EventFeedMetadata(context.Background()), err: err},
		&failedEventFeed{metadata: newSamlEventFeed(nil, "", "").EventFeedMetadata(context.Background()), err: err},
		&failedEventFeed{metadata: newGoogleLoginEventFeed(nil, "", "").EventFeedMetadata(context.Background()), err: err},
	}
}

func (f *failedEventFeed) EventFeedMetadata(_ context.Context) *v2.EventFeedMetadata {
	return f.metadata
}

func (f *failedEventFeed) ListEvents(_ context.Context, _ *timestamppb.Timestamp, _ *pagination.StreamToken) ([]*v2.Event, *pagination.StreamState, annotations.Annotations, error) {
	return nil, nil, nil, f.err
}

var _ connectorbuilder.GlobalActionProvider = (*GoogleWorkspace)(nil)

func (c *GoogleWorkspace) GlobalActions(ctx context.Context, registry actions.ActionRegistry) error {
	if err := registry.Register(ctx, updateUserStatusActionSchema, c.updateUserStatus); err != nil {
		return fmt.Errorf("google-workspace: failed to register update_user_status action: %w", err)
	}
	if err := registry.Register(ctx, transferUserDriveFilesActionSchema, c.transferUserDriveFiles); err != nil {
		return fmt.Errorf("google-workspace: failed to register transfer_user_drive_files action: %w", err)
	}
	if err := registry.Register(ctx, changeUserPrimaryEmailActionSchema, c.changeUserPrimaryEmail); err != nil {
		return fmt.Errorf("google-workspace: failed to register change_user_primary_email action: %w", err)
	}
	if err := registry.Register(ctx, disableUserActionSchema, c.disableUserActionHandler); err != nil {
		return fmt.Errorf("google-workspace: failed to register disable_user action: %w", err)
	}
	if err := registry.Register(ctx, enableUserActionSchema, c.enableUserActionHandler); err != nil {
		return fmt.Errorf("google-workspace: failed to register enable_user action: %w", err)
	}
	if err := registry.Register(ctx, transferUserCalendarActionSchema, c.transferUserCalendar); err != nil {
		return fmt.Errorf("google-workspace: failed to register transfer_user_calendar action: %w", err)
	}
	if err := registry.Register(ctx, updateUserGlobalActionSchema, c.updateUserActionHandler); err != nil {
		return fmt.Errorf("google-workspace: failed to register update_user action: %w", err)
	}

	return nil
}

// DefaultCapabilitiesBuilder returns all resource types unconditionally so that
// the generated capabilities are always complete regardless of connector configuration.
func DefaultCapabilitiesBuilder() connectorbuilder.ConnectorBuilderV2 {
	return &defaultCapabilitiesBuilder{}
}

type defaultCapabilitiesBuilder struct{}

func (d *defaultCapabilitiesBuilder) Metadata(_ context.Context) (*v2.ConnectorMetadata, error) {
	return &v2.ConnectorMetadata{DisplayName: googleWorkspaceAppDisplayName}, nil
}

func (d *defaultCapabilitiesBuilder) Validate(_ context.Context) (annotations.Annotations, error) {
	return nil, nil
}

func (d *defaultCapabilitiesBuilder) ResourceSyncers(_ context.Context) []connectorbuilder.ResourceSyncerV2 {
	return []connectorbuilder.ResourceSyncerV2{
		roleBuilder(nil, "", false),
		userBuilder(nil, "", ""),
		groupBuilder(nil, "", ""),
		newApplicationResource(nil, "", ""),
		newOrganizationBuilder(nil),
		newOrgUnitBuilder(nil, "", nil),
		newRoleAssignmentBuilder(nil, "", nil),
	}
}

func (d *defaultCapabilitiesBuilder) EventFeeds(_ context.Context) []connectorbuilder.EventFeed {
	return []connectorbuilder.EventFeed{
		newUsageEventFeed(nil, "", ""),
		newAdminEventFeed(nil),
		newSamlEventFeed(nil, "", ""),
		newGoogleLoginEventFeed(nil, "", ""),
	}
}

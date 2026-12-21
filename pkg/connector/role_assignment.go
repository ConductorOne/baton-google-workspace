package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/session"
	sdkEntitlement "github.com/conductorone/baton-sdk/pkg/types/entitlement"
	sdkGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/types/sessions"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	admin "google.golang.org/api/admin/directory/v1"
	"google.golang.org/grpc/codes"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

const (
	roleAssignmentAssignedEntitlement = "assigned"
	roleScopeOrgUnit                  = "ORG_UNIT"

	scopeKeyOrganization = "organization"
	scopeKeyOrgUnit      = "org_unit"

	// roleAssignmentsPerPage is a soft cap on the role assignment bindings one List call returns. A role's
	// bindings are never split, so a page can go over it by one role's worth.
	roleAssignmentsPerPage = 1000
	// rolesPerListPage caps the roles one List call lists assignments for. Each role's
	// assignments are listed in full, so this bounds the API calls and memory of one page.
	rolesPerListPage = 10
)

var (
	// roleAssignmentCacheNamespace caches a role's assignments by binding resource ID for
	// the rest of the sync, so the bindings of one role share a single listing.
	roleAssignmentCacheNamespace = sessions.WithPrefix("role_assignment_cache")
)

// roleScope identifies a scope binding: one role at one scope. An empty orgUnitID is the
// whole organization (scopeType CUSTOMER).
type roleScope struct {
	roleID    string
	orgUnitID string
}

// resourceID is the binding's resource ID: <roleID>-<scope resource ID>, where the scope is
// the immutable customer ID for the whole organization or the bare org unit ID. C1 builds
// the same ID when it provisions a role at a scope that has no synced binding yet, and finds
// the synced binding by it. Role IDs are numeric, so the first "-" ends the role.
func (s roleScope) resourceID(customerID string) string {
	if s.orgUnitID == "" {
		return s.roleID + "-" + customerID
	}
	return s.roleID + "-" + s.orgUnitID
}

// parseRoleAssignmentID parses a binding resource ID. A scope equal to the customer ID is the
// whole organization; any other scope is an org unit.
func parseRoleAssignmentID(id, customerID string) (roleScope, error) {
	roleID, scopeID, ok := strings.Cut(id, "-")
	if !ok || roleID == "" || scopeID == "" {
		return roleScope{}, uhttp.WrapErrors(codes.InvalidArgument, fmt.Sprintf("google-workspace: invalid role assignment ID %q", id))
	}
	if scopeID == customerID {
		return roleScope{roleID: roleID}, nil
	}
	return roleScope{roleID: roleID, orgUnitID: scopeID}, nil
}

// cacheKey keys a binding's assignments in the session cache and in a role's listing. Unlike
// the resource ID, it doesn't need the customer ID.
func (s roleScope) cacheKey() string {
	if s.orgUnitID == "" {
		return s.roleID + ":" + scopeKeyOrganization
	}
	return s.roleID + ":" + scopeKeyOrgUnit + ":" + s.orgUnitID
}

// String names the binding in logs and errors.
func (s roleScope) String() string {
	if s.orgUnitID == "" {
		return "role " + s.roleID + " at the organization"
	}
	return "role " + s.roleID + " at org unit " + s.orgUnitID
}

// bindingScope returns the role and scope a binding stands for. It reads the scope binding
// trait, as the Azure connector does, and falls back to the resource ID when the trait is
// absent or can't be read.
func (o *roleAssignmentResourceType) bindingScope(ctx context.Context, r *v2.Resource) (roleScope, error) {
	trait, err := rs.GetScopeBindingTrait(r)
	if err != nil || trait == nil {
		customerID, err := o.resolveCustomerID(ctx)
		if err != nil {
			return roleScope{}, err
		}
		return parseRoleAssignmentID(r.GetId().GetResource(), customerID)
	}
	roleID := trait.GetRoleId().GetResource()
	if roleID == "" || trait.GetRoleId().GetResourceType() != resourceTypeRole.Id {
		return roleScope{}, uhttp.WrapErrors(codes.InvalidArgument, fmt.Sprintf("google-workspace: role assignment %q has no admin role", r.GetId().GetResource()))
	}
	scope := trait.GetScopeResourceId()
	switch {
	case scope.GetResourceType() == resourceTypeOrganization.Id && scope.GetResource() != "":
		return roleScope{roleID: roleID}, nil
	case scope.GetResourceType() == resourceTypeOrgUnit.Id && scope.GetResource() != "":
		return roleScope{roleID: roleID, orgUnitID: bareOrgUnitID(scope.GetResource())}, nil
	}
	return roleScope{}, uhttp.WrapErrors(codes.InvalidArgument, fmt.Sprintf("google-workspace: role assignment %q has an unsupported scope %s:%s",
		r.GetId().GetResource(), scope.GetResourceType(), scope.GetResource()))
}

// scopeOf returns the scope of an assignment, and false for a scope type it doesn't know.
func scopeOf(a *admin.RoleAssignment) (roleScope, bool) {
	roleID := strconv.FormatInt(a.RoleId, 10)
	switch {
	case strings.EqualFold(a.ScopeType, roleScopeCustomer):
		return roleScope{roleID: roleID}, true
	case strings.EqualFold(a.ScopeType, roleScopeOrgUnit) && a.OrgUnitId != "":
		return roleScope{roleID: roleID, orgUnitID: bareOrgUnitID(a.OrgUnitId)}, true
	}
	return roleScope{}, false
}

func (s roleScope) assignment(principalID string) (*admin.RoleAssignment, error) {
	roleID, err := strconv.ParseInt(s.roleID, 10, 64)
	if err != nil {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, fmt.Sprintf("google-workspace: invalid role ID %q", s.roleID), err)
	}
	a := &admin.RoleAssignment{AssignedTo: principalID, RoleId: roleID, ScopeType: roleScopeCustomer}
	if s.orgUnitID != "" {
		a.ScopeType = roleScopeOrgUnit
		a.OrgUnitId = s.orgUnitID
	}
	return a, nil
}

// roleAssignmentResourceType syncs admin role assignments as scope bindings: a resource per
// role and scope that at least one user or group holds the role at, granted to them. Like
// the GCP and Azure connectors, it emits only bindings that exist: a role at a scope where
// nobody holds it has no resource, and a binding goes away with its last assignment.
type roleAssignmentResourceType struct {
	client            *gwclient.GoogleWorkspaceClient
	customerID        string
	resolveCustomerID customerIDResolver
	// cacheFailureLogged is set once a session store failure has been logged at Warn.
	cacheFailureLogged atomic.Bool
}

func newRoleAssignmentBuilder(client *gwclient.GoogleWorkspaceClient, customerID string, resolveCustomerID customerIDResolver) *roleAssignmentResourceType {
	return &roleAssignmentResourceType{client: client, customerID: customerID, resolveCustomerID: resolveCustomerID}
}

func (o *roleAssignmentResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return resourceTypeRoleAssignment
}

// roleAssignmentPage is the List page token: the roles page being read, the last role on it
// already returned, and that role's position. Each List call reads the roles page again, so
// it resumes after the last role by ID: a role created or deleted mid-sync can shift the
// positions. The position is the fallback when that role is gone.
type roleAssignmentPage struct {
	RolesPageToken string `json:"t,omitempty"`
	LastRoleID     string `json:"r,omitempty"`
	Offset         int    `json:"o,omitempty"`
}

// resumeAt returns the index of the first role on the page not yet returned.
func (p roleAssignmentPage) resumeAt(roles []*admin.Role) int {
	if p.LastRoleID != "" {
		for i, r := range roles {
			if r != nil && strconv.FormatInt(r.RoleId, 10) == p.LastRoleID {
				return i + 1
			}
		}
	}
	return min(p.Offset, len(roles))
}

func (o *roleAssignmentResourceType) List(ctx context.Context, _ *v2.ResourceId, attrs rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	var page roleAssignmentPage
	if tok := attrs.PageToken.Token; tok != "" {
		if err := json.Unmarshal([]byte(tok), &page); err != nil {
			return nil, nil, fmt.Errorf("google-workspace: invalid role assignment page token: %w", err)
		}
	}

	customerID, err := o.resolveCustomerID(ctx)
	if err != nil {
		return nil, nil, err
	}
	roles, err := o.client.ListRoles(ctx, o.customerID, page.RolesPageToken)
	if err != nil {
		return nil, nil, err
	}
	ous, err := o.client.ListOrgUnits(ctx, o.customerID)
	if err != nil {
		return nil, nil, err
	}
	ouPaths := make(map[string]string, len(ous.OrganizationUnits))
	for _, ou := range ous.OrganizationUnits {
		if ou != nil && ou.OrgUnitId != "" {
			ouPaths[bareOrgUnitID(ou.OrgUnitId)] = ou.OrgUnitPath
		}
	}

	var rv []*v2.Resource
	start := page.resumeAt(roles.Items)
	i := start
	end := min(len(roles.Items), start+rolesPerListPage)
	lastRoleID := ""
	for ; i < end && len(rv) < roleAssignmentsPerPage; i++ {
		role := roles.Items[i]
		if role == nil {
			continue
		}
		roleID := strconv.FormatInt(role.RoleId, 10)
		lastRoleID = roleID
		byScope, err := o.loadRoleAssignments(ctx, attrs.Session, roleID)
		if err != nil {
			return nil, nil, err
		}
		bindings, err := roleAssignmentBindings(ctx, role, byScope, customerID, ouPaths)
		if err != nil {
			return nil, nil, err
		}
		rv = append(rv, bindings...)
	}

	next := roleAssignmentPage{RolesPageToken: page.RolesPageToken, LastRoleID: lastRoleID, Offset: i}
	if i >= len(roles.Items) {
		if roles.NextPageToken == "" {
			return rv, nil, nil
		}
		next = roleAssignmentPage{RolesPageToken: roles.NextPageToken}
	}
	tok, err := json.Marshal(next)
	if err != nil {
		return nil, nil, fmt.Errorf("google-workspace: failed to build role assignment page token: %w", err)
	}
	return rv, &rs.SyncOpResults{NextPageToken: string(tok)}, nil
}

// roleAssignmentBindings returns a binding for each scope the role is held at, in a stable
// order: the organization first, then org units by ID.
func roleAssignmentBindings(ctx context.Context, role *admin.Role, byScope map[roleScope][]cachedAssignment, customerID string, ouPaths map[string]string) ([]*v2.Resource, error) {
	roleID := strconv.FormatInt(role.RoleId, 10)
	scopes := make([]roleScope, 0, len(byScope))
	for scope := range byScope {
		scopes = append(scopes, scope)
	}
	sort.Slice(scopes, func(i, j int) bool { return scopes[i].orgUnitID < scopes[j].orgUnitID })

	var rv []*v2.Resource
	for _, scope := range scopes {
		if scope.orgUnitID == "" {
			r, err := roleAssignmentResource(role, scope, customerID, organizationResourceID(customerID), organizationScopeName)
			if err != nil {
				return nil, err
			}
			rv = append([]*v2.Resource{r}, rv...)
			continue
		}
		name, ok := ouPaths[scope.orgUnitID]
		if !ok {
			// Not in the org unit listing, which was read before the assignments: most likely
			// created in between. Keep the binding so its grants aren't lost; the next sync
			// emits the org unit.
			ctxzap.Extract(ctx).Warn("google-workspace: role assigned at an org unit missing from the org unit list",
				zap.String("role_id", roleID), zap.String("org_unit_id", scope.orgUnitID))
			name = "org unit " + scope.orgUnitID
		}
		r, err := roleAssignmentResource(role, scope, customerID,
			&v2.ResourceId{ResourceType: resourceTypeOrgUnit.Id, Resource: scope.orgUnitID}, name)
		if err != nil {
			return nil, err
		}
		rv = append(rv, r)
	}
	return rv, nil
}

func roleAssignmentResource(role *admin.Role, scope roleScope, customerID string, scopeResourceID *v2.ResourceId, scopeName string) (*v2.Resource, error) {
	r, err := rs.NewScopeBindingResource(
		fmt.Sprintf("%s (%s)", role.RoleName, scopeName),
		resourceTypeRoleAssignment,
		scope.resourceID(customerID),
		[]rs.ScopeBindingTraitOption{
			rs.WithRoleScopeRoleId(&v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: scope.roleID}),
			rs.WithRoleScopeResourceId(scopeResourceID),
		},
		rs.WithParentResourceID(scopeResourceID),
		// The role's profile, so the binding's entitlement can carry the role's duties.
		rs.WithResourceProfile(roleProfile(role)),
	)
	if err != nil {
		return nil, fmt.Errorf("google-workspace: failed to create role assignment resource for %s: %w", scope, err)
	}
	return r, nil
}

func (o *roleAssignmentResourceType) Entitlements(_ context.Context, resource *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	e := sdkEntitlement.NewAssignmentEntitlement(resource, roleAssignmentAssignedEntitlement,
		sdkEntitlement.WithGrantableTo(resourceTypeUser, resourceTypeGroup),
		sdkEntitlement.WithDisplayName(resource.GetDisplayName()),
		sdkEntitlement.WithDescription(fmt.Sprintf("Assigned the %s admin role in Google Workspace", resource.GetDisplayName())),
	)
	// Only directory-verified system roles carry prebuilt role duties, as on the role's member
	// entitlement.
	fields := resource.GetProfile().GetFields()
	if fields[roleProfileIsSystemRole].GetBoolValue() {
		sdkEntitlement.WithDuties(roleDutyMappingsFor(fields["role_name"].GetStringValue())...)(e)
	}
	return []*v2.Entitlement{e}, nil, nil
}

// cachedAssignment is the part of a role assignment a grant needs.
type cachedAssignment struct {
	ID           int64  `json:"id"`
	AssignedTo   string `json:"to"`
	AssigneeType string `json:"type,omitempty"`
	Condition    string `json:"cond,omitempty"`
}

func (o *roleAssignmentResourceType) Grants(ctx context.Context, resource *v2.Resource, attrs rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	scope, err := o.bindingScope(ctx, resource)
	if err != nil {
		return nil, nil, err
	}
	assignments, err := o.assignmentsAt(ctx, attrs.Session, scope)
	if err != nil {
		return nil, nil, err
	}
	rv := make([]*v2.Grant, 0, len(assignments))
	for _, a := range assignments {
		principal, opts, err := roleAssignmentPrincipal(a.AssignedTo, a.AssigneeType)
		if err != nil {
			return nil, nil, err
		}
		if a.Condition != "" {
			// A condition limits one principal's assignment, not the role at the scope, so it
			// belongs on the grant, as in the Azure connector. C1 shows it but doesn't send it
			// back on revoke.
			opts = append(opts, sdkGrant.WithGrantMetadata(map[string]any{"condition": a.Condition}))
		}
		g := sdkGrant.NewGrant(resource, roleAssignmentAssignedEntitlement, principal, opts...)
		g.Id = strconv.FormatInt(a.ID, 10)
		rv = append(rv, g)
	}
	return rv, nil, nil
}

// roleAssignmentPrincipal returns the principal of a role assignment. A group's assignment
// expands to the group's members.
func roleAssignmentPrincipal(assignedTo, assigneeType string) (*v2.ResourceId, []sdkGrant.GrantOption, error) {
	if strings.EqualFold(assigneeType, "group") {
		id, err := rs.NewResourceID(resourceTypeGroup, assignedTo)
		if err != nil {
			return nil, nil, fmt.Errorf("google-workspace: failed to create group resource ID for role assignment: %w", err)
		}
		return id, []sdkGrant.GrantOption{sdkGrant.WithAnnotation(&v2.GrantExpandable{
			EntitlementIds: []string{fmt.Sprintf("group:%s:member", assignedTo)},
		})}, nil
	}
	id, err := rs.NewResourceID(resourceTypeUser, assignedTo)
	if err != nil {
		return nil, nil, fmt.Errorf("google-workspace: failed to create user resource ID for role assignment: %w", err)
	}
	return id, nil, nil
}

// assignmentsAt returns the assignments of the binding's role at its scope. List lists each
// role's assignments once and caches them by scope for the rest of the sync. List emits a
// binding only where the role has assignments, so every binding it emitted has a cache entry:
// one session read answers Grants. A missing entry, a failing session store or no session
// lists the role again.
func (o *roleAssignmentResourceType) assignmentsAt(ctx context.Context, ss sessions.SessionStore, scope roleScope) ([]cachedAssignment, error) {
	if ss != nil {
		got, found, err := session.GetJSON[[]cachedAssignment](ctx, ss, scope.cacheKey(), roleAssignmentCacheNamespace)
		if err == nil && found {
			return got, nil
		}
		if err != nil {
			o.logCacheFailure(ctx, "google-workspace: reading cached role assignments failed, listing the role's assignments again", scope.roleID, err)
		}
	}

	byScope, err := o.loadRoleAssignments(ctx, ss, scope.roleID)
	if err != nil {
		return nil, err
	}
	return byScope[scope], nil
}

// logCacheFailure logs a session store failure. Each one costs a listing of the role's
// assignments, so a store that keeps failing multiplies API calls: the first failure is a Warn,
// later ones Debug so a down store doesn't log once per binding. A cache miss isn't a failure.
func (o *roleAssignmentResourceType) logCacheFailure(ctx context.Context, msg, roleID string, err error) {
	l := ctxzap.Extract(ctx)
	if o.cacheFailureLogged.CompareAndSwap(false, true) {
		l.Warn(msg+"; later session store failures are logged at debug", zap.String("role_id", roleID), zap.Error(err))
		return
	}
	l.Debug(msg, zap.String("role_id", roleID), zap.Error(err))
}

// loadRoleAssignments lists every assignment of the role, grouped by scope, and caches them
// for Grants. A session store that fails only costs the cache.
func (o *roleAssignmentResourceType) loadRoleAssignments(ctx context.Context, ss sessions.SessionStore, roleID string) (map[roleScope][]cachedAssignment, error) {
	byScope, err := o.listRoleAssignmentsByScope(ctx, roleID)
	if err != nil {
		return nil, err
	}
	if ss != nil && len(byScope) > 0 {
		byKey := make(map[string][]cachedAssignment, len(byScope))
		for scope, assignments := range byScope {
			byKey[scope.cacheKey()] = assignments
		}
		if err := session.SetManyJSON(ctx, ss, byKey, roleAssignmentCacheNamespace); err != nil {
			o.logCacheFailure(ctx, "google-workspace: caching role assignments failed", roleID, err)
		}
	}
	return byScope, nil
}

// listRoleAssignmentsByScope lists every assignment of the role and groups them by scope.
func (o *roleAssignmentResourceType) listRoleAssignmentsByScope(ctx context.Context, roleID string) (map[roleScope][]cachedAssignment, error) {
	l := ctxzap.Extract(ctx)
	rv := map[roleScope][]cachedAssignment{}
	pageToken := ""
	for {
		resp, err := o.client.ListRoleAssignments(ctx, o.customerID, roleID, pageToken)
		if err != nil {
			// Propagate every error, as role Grants does: an empty result would read as every
			// assignment of the role being removed.
			return nil, fmt.Errorf("google-workspace: failed to list role assignments for role %s: %w", roleID, err)
		}
		for _, a := range resp.Items {
			if a == nil {
				continue
			}
			scope, ok := scopeOf(a)
			if !ok {
				l.Warn("google-workspace: skipping role assignment with an unknown scope type",
					zap.String("role_id", roleID),
					zap.Int64("role_assignment_id", a.RoleAssignmentId),
					zap.String("scope_type", a.ScopeType))
				continue
			}
			rv[scope] = append(rv[scope], cachedAssignment{ID: a.RoleAssignmentId, AssignedTo: a.AssignedTo, AssigneeType: a.AssigneeType, Condition: a.Condition})
		}
		if resp.NextPageToken == "" {
			return rv, nil
		}
		pageToken = resp.NextPageToken
	}
}

func (o *roleAssignmentResourceType) Grant(ctx context.Context, principal *v2.Resource, entitlement *v2.Entitlement) ([]*v2.Grant, annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("google-workspace: unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if principal.GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, nil, uhttp.WrapErrors(codes.InvalidArgument, "google-workspace: user principal is required")
	}
	scope, err := o.bindingScope(ctx, entitlement.GetResource())
	if err != nil {
		return nil, nil, err
	}
	userID := principal.GetId().GetResource()
	assignment, err := scope.assignment(userID)
	if err != nil {
		return nil, nil, err
	}

	created, err := o.client.InsertRoleAssignment(ctx, o.customerID, assignment)
	switch {
	case err == nil:
		g := sdkGrant.NewGrant(entitlement.GetResource(), roleAssignmentAssignedEntitlement, principal.GetId())
		g.Id = strconv.FormatInt(created.RoleAssignmentId, 10)
		return []*v2.Grant{g}, nil, nil
	case scope.orgUnitID != "" && isGoogleAPIStatus(err, http.StatusPreconditionFailed):
		// Google's message for this ("The role has assignments made at org-unit scope") does
		// not say what is wrong.
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
			"google-workspace: role %s cannot be assigned at org unit %s: it holds privileges that apply only to the whole organization",
			scope.roleID, scope.orgUnitID), err)
	case scope.orgUnitID != "" && isGoogleAPIStatus(err, http.StatusServiceUnavailable):
		// Google answers a super admin role at an org unit with 503 "Service unavailable",
		// every time, which reads as an outage. Super admin applies only to the whole
		// organization. Look the role up only on this failure: a binding C1 builds for a role
		// at a new scope carries no role profile.
		if role, roleErr := o.client.GetRole(ctx, o.customerID, scope.roleID); roleErr == nil && role.IsSuperAdminRole {
			return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
				"google-workspace: role %s is a super admin role, which can only be assigned for the whole organization, not at org unit %s",
				scope.roleID, scope.orgUnitID), err)
		}
		return nil, nil, err
	case !isGoogleAPIStatus(err, http.StatusConflict):
		return nil, nil, err
	}

	// 409: Google allows one assignment per user, role and scope, permanent or time-limited,
	// so the user most likely holds the role here already. A 409 alone doesn't show that:
	// report success only once the assignment is found.
	existing, lookupErr := o.directAssignmentAt(ctx, scope, userID)
	if lookupErr != nil {
		return nil, nil, fmt.Errorf("google-workspace: %s is already assigned but looking up the assignment failed: %w",
			scope, lookupErr)
	}
	if existing == nil {
		// Removed since the insert, or the conflict wasn't about this user's direct assignment.
		// Grant errors aren't retried, so the request fails: say what to check.
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
			"google-workspace: inserting %s conflicted, but the user holds no direct assignment there; "+
				"the user may hold the role at this scope through a group, or the assignment was removed since", scope), err)
	}
	annos := annotations.New(&v2.GrantAlreadyExists{})
	if existing.ExpirationDetails != nil && existing.ExpirationDetails.ExpireTime != "" {
		ctxzap.Extract(ctx).Warn("google-workspace: user already holds the role at this scope through a time-limited assignment; it still expires",
			zap.Stringer("role_assignment", scope),
			zap.String(argUserID, userID),
			zap.Int64("role_assignment_id", existing.RoleAssignmentId),
			zap.String("expire_time", existing.ExpirationDetails.ExpireTime))
	}
	g := sdkGrant.NewGrant(entitlement.GetResource(), roleAssignmentAssignedEntitlement, principal.GetId())
	g.Id = strconv.FormatInt(existing.RoleAssignmentId, 10)
	return []*v2.Grant{g}, annos, nil
}

func (o *roleAssignmentResourceType) Revoke(ctx context.Context, grant *v2.Grant) (annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("google-workspace: unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if grant.GetPrincipal().GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "google-workspace: user principal is required")
	}
	scope, err := o.bindingScope(ctx, grant.GetEntitlement().GetResource())
	if err != nil {
		return nil, err
	}
	// Revoke goes by role, user and scope, never by grant ID, as in the Azure connector: C1
	// may send a placeholder, and an ID on file can be stale. Conditional or not, the user's
	// direct assignment at the scope is what the grant stands for.
	return o.revokeAssignmentAt(ctx, scope, grant.GetPrincipal().GetId().GetResource())
}

// revokeAssignmentAt deletes the user's direct assignment of the binding's role at its
// scope, found by role and user.
func (o *roleAssignmentResourceType) revokeAssignmentAt(ctx context.Context, scope roleScope, userID string) (annotations.Annotations, error) {
	l := ctxzap.Extract(ctx)
	existing, err := o.directAssignmentAt(ctx, scope, userID)
	if err != nil {
		if isUnknownUserID(err) {
			// A user Google doesn't recognize holds no assignments.
			l.Debug("google-workspace: user of the role assignment to revoke is unknown to Google",
				zap.Stringer("role_assignment", scope),
				zap.String(argUserID, userID))
			return annotations.New(&v2.GrantAlreadyRevoked{}), nil
		}
		return nil, err
	}
	if existing == nil {
		l.Debug("google-workspace: role assignment to revoke does not exist",
			zap.Stringer("role_assignment", scope),
			zap.String(argUserID, userID))
		return annotations.New(&v2.GrantAlreadyRevoked{}), nil
	}
	targetID := strconv.FormatInt(existing.RoleAssignmentId, 10)
	if err := o.client.DeleteRoleAssignment(ctx, o.customerID, targetID); err != nil {
		if isGoogleAPIStatus(err, http.StatusNotFound) {
			l.Debug("google-workspace: role assignment to revoke was removed before the delete",
				zap.Stringer("role_assignment", scope),
				zap.String(argUserID, userID),
				zap.String("role_assignment_id", targetID))
			return annotations.New(&v2.GrantAlreadyRevoked{}), nil
		}
		return nil, err
	}
	return nil, nil
}

// directAssignmentAt returns the user's direct assignment of the binding's role at its
// scope, or nil when there is none.
func (o *roleAssignmentResourceType) directAssignmentAt(ctx context.Context, scope roleScope, userID string) (*admin.RoleAssignment, error) {
	assignments, err := directUserRoleAssignments(ctx, o.client, o.customerID, scope.roleID, userID)
	if err != nil {
		return nil, err
	}
	for _, a := range assignments {
		if s, ok := scopeOf(a); ok && s == scope {
			return a, nil
		}
	}
	return nil, nil
}

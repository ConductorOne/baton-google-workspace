package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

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
	scopedRoleAssignedEntitlement = "assigned"
	roleScopeOrgUnit              = "ORG_UNIT"

	scopeKeyOrganization = "organization"
	scopeKeyOrgUnit      = "org_unit"

	// scopedRolesPerPage is a soft cap on the scoped roles one List call returns. A role's
	// bindings are never split, so a page can go over it by one role's worth.
	scopedRolesPerPage = 1000
)

var (
	// scopedRoleAssignmentsNamespace caches a role's assignments by binding resource ID for
	// the rest of the sync, so the bindings of one role share a single listing.
	scopedRoleAssignmentsNamespace = sessions.WithPrefix("scoped_role_assignments")
	// scopedRoleLoadedNamespace marks the roles whose assignments are in the cache. A
	// binding with no cache entry of a loaded role has no assignments.
	scopedRoleLoadedNamespace = sessions.WithPrefix("scoped_role_loaded")
)

// roleScope identifies a scope binding: one role at one scope. An empty orgUnitID is the
// whole organization (scopeType CUSTOMER).
type roleScope struct {
	roleID    string
	orgUnitID string
}

// resourceID is the scoped role's resource ID: <roleID>:organization or
// <roleID>:org_unit:<orgUnitID>.
func (s roleScope) resourceID() string {
	if s.orgUnitID == "" {
		return s.roleID + ":" + scopeKeyOrganization
	}
	return s.roleID + ":" + scopeKeyOrgUnit + ":" + s.orgUnitID
}

func parseScopedRoleID(id string) (roleScope, error) {
	parts := strings.Split(id, ":")
	switch {
	case len(parts) == 2 && parts[0] != "" && parts[1] == scopeKeyOrganization:
		return roleScope{roleID: parts[0]}, nil
	case len(parts) == 3 && parts[0] != "" && parts[1] == scopeKeyOrgUnit && parts[2] != "":
		return roleScope{roleID: parts[0], orgUnitID: parts[2]}, nil
	}
	return roleScope{}, uhttp.WrapErrors(codes.InvalidArgument, fmt.Sprintf("google-workspace: invalid scoped role ID %q", id))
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

// scopedRoleResourceType syncs admin roles as scope bindings: a resource per role and
// scope, granted to the users and groups holding the role at that scope. Every role is
// bound to the organization, and a role whose privileges can all be scoped to an org unit
// is also bound to every org unit. Google rejects any other role at org-unit scope (412).
type scopedRoleResourceType struct {
	client     *gwclient.GoogleWorkspaceClient
	customerID string
}

func newScopedRoleBuilder(client *gwclient.GoogleWorkspaceClient, customerID string) *scopedRoleResourceType {
	return &scopedRoleResourceType{client: client, customerID: customerID}
}

func (o *scopedRoleResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return resourceTypeScopedRole
}

// scopedRolePage is the List page token: the roles page being read and the first role on
// it not yet returned.
type scopedRolePage struct {
	RolesPageToken string `json:"t,omitempty"`
	Offset         int    `json:"o,omitempty"`
}

func (o *scopedRoleResourceType) List(ctx context.Context, _ *v2.ResourceId, attrs rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	var page scopedRolePage
	if tok := attrs.PageToken.Token; tok != "" {
		if err := json.Unmarshal([]byte(tok), &page); err != nil {
			return nil, nil, fmt.Errorf("google-workspace: invalid scoped role page token: %w", err)
		}
	}

	customerID, err := o.client.GetCustomerID(ctx, o.customerID)
	if err != nil {
		return nil, nil, err
	}
	roles, err := o.client.ListRoles(ctx, o.customerID, page.RolesPageToken)
	if err != nil {
		return nil, nil, err
	}
	scopable, err := o.orgUnitScopablePrivileges(ctx)
	if err != nil {
		return nil, nil, err
	}
	ous, err := o.client.ListOrgUnits(ctx, o.customerID)
	if err != nil {
		return nil, nil, err
	}

	var rv []*v2.Resource
	i := page.Offset
	for ; i < len(roles.Items) && len(rv) < scopedRolesPerPage; i++ {
		role := roles.Items[i]
		if role == nil {
			continue
		}
		r, err := scopedRoleResource(role, roleScope{roleID: strconv.FormatInt(role.RoleId, 10)}, organizationResourceID(customerID), "whole organization")
		if err != nil {
			return nil, nil, err
		}
		rv = append(rv, r)
		if !roleIsOrgUnitScopable(role, scopable) {
			continue
		}
		for _, ou := range ous.OrganizationUnits {
			if ou == nil || ou.OrgUnitId == "" {
				continue
			}
			ouID := bareOrgUnitID(ou.OrgUnitId)
			r, err := scopedRoleResource(role, roleScope{roleID: strconv.FormatInt(role.RoleId, 10), orgUnitID: ouID},
				&v2.ResourceId{ResourceType: resourceTypeOrgUnit.Id, Resource: ouID}, ou.OrgUnitPath)
			if err != nil {
				return nil, nil, err
			}
			rv = append(rv, r)
		}
	}

	next := scopedRolePage{RolesPageToken: page.RolesPageToken, Offset: i}
	if i >= len(roles.Items) {
		if roles.NextPageToken == "" {
			return rv, nil, nil
		}
		next = scopedRolePage{RolesPageToken: roles.NextPageToken}
	}
	tok, err := json.Marshal(next)
	if err != nil {
		return nil, nil, fmt.Errorf("google-workspace: failed to build scoped role page token: %w", err)
	}
	return rv, &rs.SyncOpResults{NextPageToken: string(tok)}, nil
}

func scopedRoleResource(role *admin.Role, scope roleScope, scopeResourceID *v2.ResourceId, scopeName string) (*v2.Resource, error) {
	r, err := rs.NewScopeBindingResource(
		fmt.Sprintf("%s (%s)", role.RoleName, scopeName),
		resourceTypeScopedRole,
		scope.resourceID(),
		[]rs.ScopeBindingTraitOption{
			rs.WithRoleScopeRoleId(&v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: scope.roleID}),
			rs.WithRoleScopeResourceId(scopeResourceID),
		},
		rs.WithParentResourceID(scopeResourceID),
	)
	if err != nil {
		return nil, fmt.Errorf("google-workspace: failed to create scoped role resource %s: %w", scope.resourceID(), err)
	}
	return r, nil
}

// orgUnitScopablePrivileges returns, for every privilege the customer's roles can hold
// (keyed by service ID and name), whether it can be granted at org-unit scope.
func (o *scopedRoleResourceType) orgUnitScopablePrivileges(ctx context.Context) (map[string]bool, error) {
	privs, err := o.client.ListPrivileges(ctx, o.customerID)
	if err != nil {
		return nil, err
	}
	rv := map[string]bool{}
	var walk func([]*admin.Privilege)
	walk = func(ps []*admin.Privilege) {
		for _, p := range ps {
			if p == nil {
				continue
			}
			rv[privilegeKey(p.ServiceId, p.PrivilegeName)] = p.IsOuScopable
			walk(p.ChildPrivileges)
		}
	}
	walk(privs.Items)
	return rv, nil
}

func privilegeKey(serviceID, name string) string {
	return serviceID + "/" + name
}

// roleIsOrgUnitScopable reports whether Google accepts the role at org-unit scope: every
// privilege it holds must be org-unit scopable. Super Admin applies to the whole
// organization only. A privilege missing from the privileges list counts as not scopable,
// so no binding is offered that Google would reject.
func roleIsOrgUnitScopable(role *admin.Role, scopable map[string]bool) bool {
	if role.IsSuperAdminRole {
		return false
	}
	for _, p := range role.RolePrivileges {
		if p == nil {
			continue
		}
		if !scopable[privilegeKey(p.ServiceId, p.PrivilegeName)] {
			return false
		}
	}
	return true
}

func (o *scopedRoleResourceType) Entitlements(_ context.Context, resource *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	e := sdkEntitlement.NewAssignmentEntitlement(resource, scopedRoleAssignedEntitlement,
		sdkEntitlement.WithGrantableTo(resourceTypeUser, resourceTypeGroup),
		sdkEntitlement.WithDisplayName(resource.GetDisplayName()),
		sdkEntitlement.WithDescription(fmt.Sprintf("Assigned the %s admin role in Google Workspace", resource.GetDisplayName())),
	)
	return []*v2.Entitlement{e}, nil, nil
}

// cachedAssignment is the part of a role assignment a grant needs.
type cachedAssignment struct {
	ID           int64  `json:"id"`
	AssignedTo   string `json:"to"`
	AssigneeType string `json:"type,omitempty"`
}

func (o *scopedRoleResourceType) Grants(ctx context.Context, resource *v2.Resource, attrs rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	scope, err := parseScopedRoleID(resource.GetId().GetResource())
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
		g := sdkGrant.NewGrant(resource, scopedRoleAssignedEntitlement, principal, opts...)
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

// assignmentsAt returns the assignments of the binding's role at its scope. The first
// binding of a role lists all of the role's assignments and caches them by scope for the
// rest of the sync. A session store that fails only costs the cache: the role is listed
// again.
func (o *scopedRoleResourceType) assignmentsAt(ctx context.Context, ss sessions.SessionStore, scope roleScope) ([]cachedAssignment, error) {
	l := ctxzap.Extract(ctx)
	if ss != nil {
		_, loaded, err := session.GetJSON[bool](ctx, ss, scope.roleID, scopedRoleLoadedNamespace)
		if err == nil && loaded {
			got, _, err := session.GetJSON[[]cachedAssignment](ctx, ss, scope.resourceID(), scopedRoleAssignmentsNamespace)
			if err == nil {
				return got, nil
			}
			l.Debug("google-workspace: reading cached role assignments failed, listing them again", zap.String("role_id", scope.roleID), zap.Error(err))
		} else if err != nil {
			l.Debug("google-workspace: reading the role assignment cache failed, listing them again", zap.String("role_id", scope.roleID), zap.Error(err))
		}
	}

	byScope, err := o.listRoleAssignmentsByScope(ctx, scope.roleID)
	if err != nil {
		return nil, err
	}
	if ss != nil {
		err := session.SetManyJSON(ctx, ss, byScope, scopedRoleAssignmentsNamespace)
		if err == nil {
			err = session.SetJSON(ctx, ss, scope.roleID, true, scopedRoleLoadedNamespace)
		}
		if err != nil {
			l.Debug("google-workspace: caching role assignments failed", zap.String("role_id", scope.roleID), zap.Error(err))
		}
	}
	return byScope[scope.resourceID()], nil
}

// listRoleAssignmentsByScope lists every assignment of the role and groups them by binding
// resource ID.
func (o *scopedRoleResourceType) listRoleAssignmentsByScope(ctx context.Context, roleID string) (map[string][]cachedAssignment, error) {
	l := ctxzap.Extract(ctx)
	rv := map[string][]cachedAssignment{}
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
			key := scope.resourceID()
			rv[key] = append(rv[key], cachedAssignment{ID: a.RoleAssignmentId, AssignedTo: a.AssignedTo, AssigneeType: a.AssigneeType})
		}
		if resp.NextPageToken == "" {
			return rv, nil
		}
		pageToken = resp.NextPageToken
	}
}

func (o *scopedRoleResourceType) Grant(ctx context.Context, principal *v2.Resource, entitlement *v2.Entitlement) ([]*v2.Grant, annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if principal.GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, nil, uhttp.WrapErrors(codes.InvalidArgument, "user principal is required")
	}
	scope, err := parseScopedRoleID(entitlement.GetResource().GetId().GetResource())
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
		g := sdkGrant.NewGrant(entitlement.GetResource(), scopedRoleAssignedEntitlement, principal.GetId())
		g.Id = strconv.FormatInt(created.RoleAssignmentId, 10)
		return []*v2.Grant{g}, nil, nil
	case isGoogleAPIStatus(err, http.StatusPreconditionFailed):
		// Google's message for this ("The role has assignments made at org-unit scope") does
		// not say what is wrong.
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
			"google-workspace: role %s cannot be assigned at org unit %s: it holds privileges that apply only to the whole organization",
			scope.roleID, scope.orgUnitID), err)
	case !isGoogleAPIStatus(err, http.StatusConflict):
		return nil, nil, err
	}

	// 409: the user already holds the role at this scope. Google allows one assignment per
	// user, role and scope, permanent or time-limited.
	annos := annotations.New(&v2.GrantAlreadyExists{})
	existing, lookupErr := o.directAssignmentAt(ctx, scope, userID)
	if lookupErr != nil {
		ctxzap.Extract(ctx).Warn("google-workspace: role already assigned but looking up the existing assignment failed",
			zap.String("scoped_role_id", scope.resourceID()),
			zap.String(argUserID, userID),
			zap.Error(lookupErr))
		return nil, annos, nil
	}
	if existing == nil {
		// The 409 came from an assignment the user doesn't hold directly, or one removed since.
		return nil, annos, nil
	}
	if existing.ExpirationDetails != nil && existing.ExpirationDetails.ExpireTime != "" {
		ctxzap.Extract(ctx).Warn("google-workspace: user already holds the role at this scope through a time-limited assignment; it still expires",
			zap.String("scoped_role_id", scope.resourceID()),
			zap.String(argUserID, userID),
			zap.Int64("role_assignment_id", existing.RoleAssignmentId),
			zap.String("expire_time", existing.ExpirationDetails.ExpireTime))
	}
	g := sdkGrant.NewGrant(entitlement.GetResource(), scopedRoleAssignedEntitlement, principal.GetId())
	g.Id = strconv.FormatInt(existing.RoleAssignmentId, 10)
	return []*v2.Grant{g}, annos, nil
}

func (o *scopedRoleResourceType) Revoke(ctx context.Context, grant *v2.Grant) (annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if grant.GetPrincipal().GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "user principal is required")
	}
	scope, err := parseScopedRoleID(grant.GetEntitlement().GetResource().GetId().GetResource())
	if err != nil {
		return nil, err
	}
	userID := grant.GetPrincipal().GetId().GetResource()
	l := ctxzap.Extract(ctx)

	targetID := grant.GetId()
	if !isRoleAssignmentID(targetID) {
		// C1 sends a placeholder when it has no grant ID on file. The binding names a single
		// assignment, since Google allows one per user, role and scope, so look it up.
		existing, err := o.directAssignmentAt(ctx, scope, userID)
		if err != nil {
			return nil, err
		}
		if existing == nil {
			l.Debug("google-workspace: role assignment to revoke does not exist",
				zap.String("scoped_role_id", scope.resourceID()),
				zap.String(argUserID, userID))
			return annotations.New(&v2.GrantAlreadyRevoked{}), nil
		}
		targetID = strconv.FormatInt(existing.RoleAssignmentId, 10)
	}

	if err := o.client.DeleteRoleAssignment(ctx, o.customerID, targetID); err != nil {
		if isGoogleAPIStatus(err, http.StatusNotFound) {
			l.Debug("google-workspace: role assignment to revoke does not exist",
				zap.String("scoped_role_id", scope.resourceID()),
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
func (o *scopedRoleResourceType) directAssignmentAt(ctx context.Context, scope roleScope, userID string) (*admin.RoleAssignment, error) {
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

package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	sdkEntitlement "github.com/conductorone/baton-sdk/pkg/types/entitlement"
	sdkGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	admin "google.golang.org/api/admin/directory/v1"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

const (
	roleMemberEntitlement = "member"
	// roleScopeCustomer is the organization-wide scope. Grant always creates assignments at
	// this scope.
	roleScopeCustomer = "CUSTOMER"
)

type roleResourceType struct {
	resourceType *v2.ResourceType
	client       *gwclient.GoogleWorkspaceClient
	customerId   string
	// scopedRoles is set by use-scoped-roles: assignments are synced on role_assignment
	// resources, and a role has no member entitlement or grants of its own.
	scopedRoles bool
}

func (o *roleResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return o.resourceType
}

func (o *roleResourceType) List(ctx context.Context, _ *v2.ResourceId, attrs rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	l := ctxzap.Extract(ctx)
	bag := &pagination.Bag{}
	err := bag.Unmarshal(attrs.PageToken.Token)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to unmarshal pagination token in role List: %w", err)
	}
	if bag.Current() == nil {
		bag.Push(pagination.PageState{
			ResourceTypeID: resourceTypeRole.Id,
		})
	}
	roles, err := o.client.ListRoles(ctx, o.customerId, bag.PageToken())
	if err != nil {
		return nil, nil, err
	}

	rv := make([]*v2.Resource, 0, len(roles.Items))
	for _, r := range roles.Items {
		tempRoleId := strconv.FormatInt(r.RoleId, 10)
		if tempRoleId == "" {
			l.Error("role had no id", zap.String("name", r.RoleName))
			continue
		}
		annos := &v2.V1Identifier{
			Id: tempRoleId,
		}
		roleResource, err := rs.NewRoleResource(r.RoleName, resourceTypeRole, tempRoleId, nil, rs.WithAnnotation(annos), rs.WithResourceProfile(roleProfile(r)))
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create role resource in List: %w", err)
		}
		rv = append(rv, roleResource)
	}
	nextPage, err := bag.NextToken(roles.NextPageToken)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate next page token in role List: %w", err)
	}
	return rv, &rs.SyncOpResults{NextPageToken: nextPage}, nil
}

func (o *roleResourceType) Entitlements(ctx context.Context, resource *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	if o.scopedRoles {
		return nil, nil, nil
	}
	var annos annotations.Annotations
	annos.Update(&v2.V1Identifier{
		Id: V1MembershipEntitlementID(resource.Id.Resource),
	})
	member := sdkEntitlement.NewAssignmentEntitlement(resource, roleMemberEntitlement, sdkEntitlement.WithGrantableTo(resourceTypeUser, resourceTypeGroup))
	member.Description = fmt.Sprintf("Has the %s role in Google Workspace", resource.DisplayName)
	member.Annotations = annos
	member.DisplayName = fmt.Sprintf("%s Role Member", resource.DisplayName)
	// Only directory-verified system roles can carry prebuilt role duties.
	if resource.GetProfile().GetFields()[roleProfileIsSystemRole].GetBoolValue() {
		sdkEntitlement.WithDuties(roleDutyMappingsFor(resource.DisplayName)...)(member)
	}
	return []*v2.Entitlement{member}, nil, nil
}

func (o *roleResourceType) Grants(ctx context.Context, resource *v2.Resource, attrs rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	if o.scopedRoles {
		return nil, nil, nil
	}
	bag := &pagination.Bag{}
	err := bag.Unmarshal(attrs.PageToken.Token)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to unmarshal pagination token in role Grants: %w", err)
	}

	if bag.Current() == nil {
		bag.Push(pagination.PageState{
			ResourceTypeID: resource.Id.ResourceType,
			ResourceID:     resource.Id.Resource,
		})
	}

	roleAssignments, err := o.client.ListRoleAssignments(ctx, o.customerId, resource.Id.Resource, bag.PageToken())
	if err != nil {
		// Propagate ALL errors (including 404). Returning an empty grant list with a nil
		// error would make c1 treat the role as having zero assignments and prune every
		// existing role membership — a silent mass false-revocation if the 404/5xx/429 was
		// transient or the role was deleted mid-sync. Failing the sync is the safe choice;
		// nothing is pruned and the next sync recovers. (Mirrors groupResourceType.Grants.)
		return nil, nil, fmt.Errorf("google-workspace: failed to list role assignments for role %s: %w", resource.Id.Resource, err)
	}
	var rv []*v2.Grant
	for _, roleAssignment := range roleAssignments.Items {
		tempRoleAssignmentId := strconv.FormatInt(roleAssignment.RoleAssignmentId, 10)
		opts := []sdkGrant.GrantOption{}
		v1Identifier := &v2.V1Identifier{
			Id: tempRoleAssignmentId,
		}
		opts = append(opts, sdkGrant.WithAnnotation(v1Identifier))

		rmID, principalOpts, err := roleAssignmentPrincipal(roleAssignment.AssignedTo, roleAssignment.AssigneeType)
		if err != nil {
			return nil, nil, err
		}
		opts = append(opts, principalOpts...)

		grant := sdkGrant.NewGrant(resource, roleMemberEntitlement, rmID, opts...)
		grant.Id = tempRoleAssignmentId
		rv = append(rv, grant)
	}

	nextPage, err := bag.NextToken(roleAssignments.NextPageToken)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate next page token in role Grants: %w", err)
	}

	return rv, &rs.SyncOpResults{NextPageToken: nextPage}, nil
}

func roleBuilder(client *gwclient.GoogleWorkspaceClient, customerId string, scopedRoles bool) *roleResourceType {
	rt := resourceTypeRole
	if scopedRoles {
		// With scoped roles a role has no entitlements or grants, so the SDK needn't ask.
		// Annotate a copy: resourceTypeRole is shared with the flat model.
		rt = proto.Clone(resourceTypeRole).(*v2.ResourceType)
		annos := annotations.Annotations(rt.GetAnnotations())
		annos.Update(&v2.SkipEntitlementsAndGrants{})
		rt.Annotations = annos
	}
	return &roleResourceType{
		resourceType: rt,
		client:       client,
		customerId:   customerId,
		scopedRoles:  scopedRoles,
	}
}

const roleProfileIsSystemRole = "is_system_role"

func roleProfile(role *admin.Role) map[string]interface{} {
	profile := make(map[string]interface{})
	profile["role_id"] = role.RoleId
	profile["role_name"] = role.RoleName
	profile[roleProfileIsSystemRole] = role.IsSystemRole
	return profile
}

func (o *roleResourceType) Grant(ctx context.Context, principal *v2.Resource, entitlement *v2.Entitlement) ([]*v2.Grant, annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if principal.GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, nil, uhttp.WrapErrors(codes.InvalidArgument, "user principal is required")
	}

	tempRoleId, err := strconv.ParseInt(entitlement.Resource.Id.Resource, 10, 64)
	if err != nil {
		return nil, nil, uhttp.WrapErrors(codes.InvalidArgument, "failed to convert roleId to integer", err)
	}
	assignment, err := o.client.InsertRoleAssignment(ctx, o.customerId, &admin.RoleAssignment{
		AssignedTo: principal.GetId().GetResource(),
		RoleId:     tempRoleId,
		ScopeType:  roleScopeCustomer,
	})
	if err != nil {
		if !isGoogleAPIStatus(err, http.StatusConflict) {
			return nil, nil, err
		}
		// Google returns 409 only when the user already holds the role at CUSTOMER scope, the
		// scope Grant creates. No grant ID is returned: Revoke finds the assignment by role
		// and user, not by ID.
		return nil, annotations.New(&v2.GrantAlreadyExists{}), nil
	}

	grant := sdkGrant.NewGrant(entitlement.Resource, roleMemberEntitlement, principal.GetId())
	grant.Id = strconv.FormatInt(assignment.RoleAssignmentId, 10)
	return []*v2.Grant{grant}, nil, nil
}

func (o *roleResourceType) Revoke(ctx context.Context, grant *v2.Grant) (annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if grant.Principal.GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "user principal is required")
	}
	l := ctxzap.Extract(ctx)
	roleID := grant.GetEntitlement().GetResource().GetId().GetResource()
	userID := grant.GetPrincipal().GetId().GetResource()

	if !isRoleAssignmentID(grant.GetId()) {
		// C1 sends a placeholder instead of a real grant ID when it has none on file: an empty
		// string, sdkGrant.UnknownGrantId, or a random KSUID (real IDs are int64). Revoke
		// doesn't need the ID, but how often this happens is worth tracking.
		l.Info("google-workspace: revoke request has no role assignment ID",
			zap.String("role_id", roleID),
			zap.String(argUserID, userID),
			zap.String("grant_id", grant.GetId()))
	}

	// Revoke goes by role and user, never by grant.Id. The c1z keeps one grant per user and
	// role, so when the user holds the role at several scopes, the ID C1 has on file can
	// name any of those assignments, including an org-unit one C1 didn't create. Grant only
	// creates CUSTOMER-scoped assignments, so that is the only scope Revoke removes.
	assignments, err := o.directUserRoleAssignments(ctx, roleID, userID)
	if err != nil {
		if isUnknownUserID(err) {
			// Google doesn't recognize the user ID at all, so the user holds no role. A user
			// deleted recently still resolves: the lookup succeeds with no assignments.
			l.Info("google-workspace: user to revoke the role from is unknown to Google",
				zap.String("role_id", roleID),
				zap.String(argUserID, userID))
			return annotations.New(&v2.GrantAlreadyRevoked{}), nil
		}
		return nil, err
	}
	if len(assignments) == 0 {
		l.Debug("google-workspace: role assignment to revoke does not exist",
			zap.String("role_id", roleID),
			zap.String(argUserID, userID))
		return annotations.New(&v2.GrantAlreadyRevoked{}), nil
	}
	target := customerScopedAssignment(assignments)
	if target == nil {
		return nil, orgUnitOnlyError(assignments, roleID, userID)
	}

	targetID := strconv.FormatInt(target.RoleAssignmentId, 10)
	if len(assignments) > 1 {
		// Org-unit assignments are left in place, so the next sync still reports the user as
		// a member of the role.
		l.Info("google-workspace: revoking the CUSTOMER-scoped role assignment; the user keeps other assignments of the role",
			zap.String("role_id", roleID),
			zap.String(argUserID, userID),
			zap.String("role_assignment_id", targetID),
			zap.Strings("remaining_role_assignment_ids", otherAssignmentIDs(assignments, target)))
	}
	err = o.client.DeleteRoleAssignment(ctx, o.customerId, targetID)
	if err != nil {
		if isGoogleAPIStatus(err, http.StatusNotFound) {
			return annotations.New(&v2.GrantAlreadyRevoked{}), nil
		}
		return nil, err
	}
	return nil, nil
}

// orgUnitOnlyError is returned when the user holds the role only through org-unit
// assignments. C1 can't tell those apart from the organization-wide assignment it grants, and
// none of them is what Grant created, so Revoke leaves them to an admin.
func orgUnitOnlyError(assignments []*admin.RoleAssignment, roleID, userID string) error {
	descs := make([]string, 0, len(assignments))
	for _, a := range assignments {
		descs = append(descs, fmt.Sprintf("%d (%s)", a.RoleAssignmentId, a.ScopeType))
	}
	return uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf(
		"google-workspace: cannot revoke role %s from user %s: the user holds it only through org-unit assignments (%s) "+
			"and this connector revokes only the organization-wide assignment; remove them in the Google Admin console",
		roleID, userID, strings.Join(descs, ", ")))
}

// isUnknownUserID reports whether a role assignment lookup by userKey failed because Google
// doesn't recognize the user ID: it answers with 400 "Invalid User Id", not 404.
func isUnknownUserID(err error) bool {
	gerr := &googleapi.Error{}
	return errors.As(err, &gerr) && gerr.Code == http.StatusBadRequest &&
		strings.EqualFold(strings.TrimSpace(gerr.Message), "Invalid User Id")
}

func customerScopedAssignment(assignments []*admin.RoleAssignment) *admin.RoleAssignment {
	for _, a := range assignments {
		if strings.EqualFold(a.ScopeType, roleScopeCustomer) {
			return a
		}
	}
	return nil
}

func otherAssignmentIDs(assignments []*admin.RoleAssignment, except *admin.RoleAssignment) []string {
	ids := make([]string, 0, len(assignments))
	for _, a := range assignments {
		if a != except {
			ids = append(ids, strconv.FormatInt(a.RoleAssignmentId, 10))
		}
	}
	return ids
}

func (o *roleResourceType) directUserRoleAssignments(ctx context.Context, roleID, userID string) ([]*admin.RoleAssignment, error) {
	return directUserRoleAssignments(ctx, o.client, o.customerId, roleID, userID)
}

// directUserRoleAssignments returns the assignments of roleID held by userID directly. An
// assignment the user inherits through a group is left out: sync models it as the group's
// grant, and removing it would revoke the role from every member of that group.
func directUserRoleAssignments(ctx context.Context, client *gwclient.GoogleWorkspaceClient, customerID, roleID, userID string) ([]*admin.RoleAssignment, error) {
	var rv []*admin.RoleAssignment
	pageToken := ""
	for {
		resp, err := client.ListRoleAssignmentsForUser(ctx, customerID, userID, pageToken)
		if err != nil {
			return nil, err
		}
		for _, a := range resp.Items {
			if a == nil || strconv.FormatInt(a.RoleId, 10) != roleID || a.AssignedTo != userID {
				continue
			}
			if a.AssigneeType != "" && !strings.EqualFold(a.AssigneeType, "user") {
				continue
			}
			rv = append(rv, a)
		}
		if resp.NextPageToken == "" {
			return rv, nil
		}
		pageToken = resp.NextPageToken
	}
}

func isRoleAssignmentID(id string) bool {
	_, err := strconv.ParseInt(id, 10, 64)
	return err == nil
}

func (o *roleResourceType) Get(ctx context.Context, resourceId *v2.ResourceId, parentResourceId *v2.ResourceId) (*v2.Resource, annotations.Annotations, error) {
	l := ctxzap.Extract(ctx)

	role, err := o.client.GetRole(ctx, o.customerId, resourceId.Resource)
	if err != nil {
		return nil, nil, err
	}

	tempRoleId := strconv.FormatInt(role.RoleId, 10)
	if tempRoleId == "" {
		l.Error("role had no id", zap.String("name", role.RoleName))
		return nil, nil, nil
	}
	annos := &v2.V1Identifier{
		Id: tempRoleId,
	}
	roleResource, err := rs.NewRoleResource(role.RoleName, resourceTypeRole, tempRoleId, nil, rs.WithAnnotation(annos), rs.WithResourceProfile(roleProfile(role)))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create role resource in Get: %w", err)
	}
	return roleResource, nil, nil
}

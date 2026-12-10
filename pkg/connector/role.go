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

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

const (
	roleMemberEntitlement = "member"
)

type roleResourceType struct {
	resourceType *v2.ResourceType
	client       *gwclient.GoogleWorkspaceClient
	customerId   string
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
	var annos annotations.Annotations
	annos.Update(&v2.V1Identifier{
		Id: V1MembershipEntitlementID(resource.Id.Resource),
	})
	member := sdkEntitlement.NewAssignmentEntitlement(resource, roleMemberEntitlement, sdkEntitlement.WithGrantableTo(resourceTypeUser, resourceTypeGroup))
	member.Description = fmt.Sprintf("Has the %s role in Google Workspace", resource.DisplayName)
	member.Annotations = annos
	member.DisplayName = fmt.Sprintf("%s Role Member", resource.DisplayName)
	return []*v2.Entitlement{member}, nil, nil
}

func (o *roleResourceType) Grants(ctx context.Context, resource *v2.Resource, attrs rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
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

		var rmID *v2.ResourceId
		if strings.EqualFold(roleAssignment.AssigneeType, "group") {
			opts = append(opts, sdkGrant.WithAnnotation(&v2.GrantExpandable{
				EntitlementIds: []string{
					fmt.Sprintf("group:%s:member", roleAssignment.AssignedTo),
				},
			}))
			rmID, err = rs.NewResourceID(resourceTypeGroup, roleAssignment.AssignedTo)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to create group resource ID in role Grants: %w", err)
			}
		} else {
			rmID, err = rs.NewResourceID(resourceTypeUser, roleAssignment.AssignedTo)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to create user resource ID in role Grants: %w", err)
			}
		}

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

func roleBuilder(client *gwclient.GoogleWorkspaceClient, customerId string) *roleResourceType {
	return &roleResourceType{
		resourceType: resourceTypeRole,
		client:       client,
		customerId:   customerId,
	}
}

func roleProfile(role *admin.Role) map[string]interface{} {
	profile := make(map[string]interface{})
	profile["role_id"] = role.RoleId
	profile["role_name"] = role.RoleName
	return profile
}

func (o *roleResourceType) Grant(ctx context.Context, principal *v2.Resource, entitlement *v2.Entitlement) ([]*v2.Grant, annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if principal.GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, nil, uhttp.WrapErrors(codes.InvalidArgument, "user principal is required")
	}
	l := ctxzap.Extract(ctx)

	roleID := entitlement.GetResource().GetId().GetResource()
	userID := principal.GetId().GetResource()
	tempRoleId, err := strconv.ParseInt(roleID, 10, 64)
	if err != nil {
		return nil, nil, uhttp.WrapErrors(codes.InvalidArgument, "failed to convert roleId to integer", err)
	}
	assignment, err := o.client.InsertRoleAssignment(ctx, o.customerId, &admin.RoleAssignment{
		AssignedTo: userID,
		RoleId:     tempRoleId,
		ScopeType:  "CUSTOMER",
	})
	if err != nil {
		if !isGoogleAPIStatus(err, http.StatusConflict) {
			return nil, nil, err
		}
		// The user already holds this role. Look up the existing assignment so its ID is
		// returned as the grant ID: without it C1 has no connector grant ID on file and a later
		// Revoke arrives with a placeholder ID that cannot be deleted directly.
		annos := annotations.New(&v2.GrantAlreadyExists{})
		existing, lookupErr := o.findUserRoleAssignmentIDs(ctx, roleID, userID)
		if lookupErr != nil {
			// The grant itself is in the desired state; Revoke can still resolve the assignment
			// by role and user, so don't fail the grant over the lookup.
			l.Warn("google-workspace-v2: role already assigned but failed to look up existing assignment",
				zap.String("role_id", roleID), zap.String(argUserID, userID), zap.Error(lookupErr))
			return nil, annos, nil
		}
		if len(existing) == 0 {
			return nil, annos, nil
		}
		grant := sdkGrant.NewGrant(entitlement.Resource, roleMemberEntitlement, principal.GetId())
		grant.Id = existing[0]
		return []*v2.Grant{grant}, annos, nil
	}

	grant := sdkGrant.NewGrant(entitlement.Resource, roleMemberEntitlement, principal.GetId())
	grant.Id = strconv.FormatInt(assignment.RoleAssignmentId, 10)
	return []*v2.Grant{grant}, nil, nil
}

// Revoke removes the user's assignment(s) of the role.
//
// grant.Id is the Google role-assignment ID only when C1 has a connector grant ID on file. When it
// does not (e.g. the grant was created by a Grant call that hit 409 and returned no grant), C1
// sends a placeholder ID instead. Deleting by that ID returns 404 even though the user still holds
// the role, so a 404 or a non-numeric ID is never taken as proof of removal: the connector looks
// up the user's actual assignments of the role and deletes those. GrantAlreadyRevoked is returned
// only when that lookup confirms the user holds no direct assignment of the role.
func (o *roleResourceType) Revoke(ctx context.Context, grant *v2.Grant) (annotations.Annotations, error) {
	if o.client.RoleProvisioningService == nil {
		return nil, uhttp.WrapErrors(codes.FailedPrecondition, fmt.Sprintf("unable to get service for scope %s", admin.AdminDirectoryRolemanagementScope))
	}
	if grant.GetPrincipal().GetId().GetResourceType() != resourceTypeUser.Id {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "user principal is required")
	}
	l := ctxzap.Extract(ctx)

	roleID := grant.GetEntitlement().GetResource().GetId().GetResource()
	userID := grant.GetPrincipal().GetId().GetResource()
	if roleID == "" || userID == "" {
		return nil, uhttp.WrapErrors(codes.InvalidArgument, "google-workspace-v2: role revoke requires a role ID and a user ID")
	}

	if isRoleAssignmentID(grant.GetId()) {
		err := o.client.DeleteRoleAssignment(ctx, o.customerId, grant.GetId())
		if err == nil {
			return nil, nil
		}
		if !isGoogleAPIStatus(err, http.StatusNotFound) {
			return nil, err
		}
		// The recorded assignment is gone, but the user may hold the role through a different
		// assignment (e.g. re-granted outside C1). Fall through and verify by role and user.
		l.Debug("google-workspace-v2: role assignment from grant ID not found, resolving by role and user",
			zap.String("role_id", roleID), zap.String(argUserID, userID), zap.String("grant_id", grant.GetId()))
	} else {
		l.Debug("google-workspace-v2: grant ID is not a role assignment ID, resolving by role and user",
			zap.String("role_id", roleID), zap.String(argUserID, userID), zap.String("grant_id", grant.GetId()))
	}

	assignmentIDs, err := o.findUserRoleAssignmentIDs(ctx, roleID, userID)
	if err != nil {
		return nil, fmt.Errorf("google-workspace-v2: failed to resolve role assignments for revoke: %w", err)
	}
	if len(assignmentIDs) == 0 {
		l.Info("google-workspace-v2: role member is being deleted but doesn't exist",
			zap.String("group_id", roleID),
			zap.String(argUserID, userID))
		return annotations.New(&v2.GrantAlreadyRevoked{}), nil
	}

	for _, id := range assignmentIDs {
		err := o.client.DeleteRoleAssignment(ctx, o.customerId, id)
		if err != nil {
			if isGoogleAPIStatus(err, http.StatusNotFound) {
				// Deleted concurrently between the lookup and the delete; the end state holds.
				continue
			}
			return nil, err
		}
	}
	return nil, nil
}

// findUserRoleAssignmentIDs returns the IDs of the role assignments of roleID held directly by
// the user userID, following all result pages.
func (o *roleResourceType) findUserRoleAssignmentIDs(ctx context.Context, roleID, userID string) ([]string, error) {
	var ids []string
	pageToken := ""
	for {
		resp, err := o.client.ListRoleAssignmentsForAssignee(ctx, o.customerId, roleID, userID, pageToken)
		if err != nil {
			return nil, err
		}
		for _, ra := range resp.Items {
			if ra == nil || ra.RoleAssignmentId == 0 {
				continue
			}
			// Filter client-side too: never delete an assignment for another role or assignee.
			if strconv.FormatInt(ra.RoleId, 10) != roleID || ra.AssignedTo != userID {
				continue
			}
			if strings.EqualFold(ra.AssigneeType, "group") {
				continue
			}
			ids = append(ids, strconv.FormatInt(ra.RoleAssignmentId, 10))
		}
		if resp.NextPageToken == "" || resp.NextPageToken == pageToken {
			return ids, nil
		}
		pageToken = resp.NextPageToken
	}
}

// isRoleAssignmentID reports whether id can be a Google role-assignment ID (a positive int64).
func isRoleAssignmentID(id string) bool {
	n, err := strconv.ParseInt(id, 10, 64)
	return err == nil && n > 0
}

func isGoogleAPIStatus(err error, status int) bool {
	gerr := &googleapi.Error{}
	return errors.As(err, &gerr) && gerr.Code == status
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

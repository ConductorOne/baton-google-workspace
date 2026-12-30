package connector

import (
	"context"
	"fmt"
	"strings"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	admin "google.golang.org/api/admin/directory/v1"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

// orgUnitIDPrefix is the prefix the orgunits API puts on org unit IDs. Role assignments
// return the ID without it, and roleAssignments.insert rejects it (400 "Invalid Org Unit"),
// so resource IDs use the bare form.
const orgUnitIDPrefix = "id:"

func bareOrgUnitID(id string) string {
	return strings.TrimPrefix(id, orgUnitIDPrefix)
}

// orgUnitResourceType syncs the org units below the root.
type orgUnitResourceType struct {
	client            *gwclient.GoogleWorkspaceClient
	customerID        string
	resolveCustomerID customerIDResolver
}

func newOrgUnitBuilder(client *gwclient.GoogleWorkspaceClient, customerID string, resolveCustomerID customerIDResolver) *orgUnitResourceType {
	return &orgUnitResourceType{client: client, customerID: customerID, resolveCustomerID: resolveCustomerID}
}

func (o *orgUnitResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return resourceTypeOrgUnit
}

func (o *orgUnitResourceType) List(ctx context.Context, _ *v2.ResourceId, _ rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	customerID, err := o.resolveCustomerID(ctx)
	if err != nil {
		return nil, nil, err
	}
	ous, err := o.client.ListOrgUnits(ctx, o.customerID)
	if err != nil {
		return nil, nil, err
	}
	rv := make([]*v2.Resource, 0, len(ous.OrganizationUnits))
	for _, ou := range ous.OrganizationUnits {
		if ou == nil || ou.OrgUnitId == "" {
			continue
		}
		r, err := orgUnitResource(ou, customerID)
		if err != nil {
			return nil, nil, err
		}
		rv = append(rv, r)
	}
	return rv, nil, nil
}

func (o *orgUnitResourceType) Entitlements(_ context.Context, _ *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	return nil, nil, nil
}

func (o *orgUnitResourceType) Grants(_ context.Context, _ *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	return nil, nil, nil
}

// orgUnitResource builds an org unit resource. A top-level org unit's parent is the
// organization; any other's is its parent org unit.
func orgUnitResource(ou *admin.OrgUnit, customerID string) (*v2.Resource, error) {
	id := bareOrgUnitID(ou.OrgUnitId)
	parent := organizationResourceID(customerID)
	if ou.ParentOrgUnitPath != "/" && ou.ParentOrgUnitId != "" {
		parent = &v2.ResourceId{ResourceType: resourceTypeOrgUnit.Id, Resource: bareOrgUnitID(ou.ParentOrgUnitId)}
	}
	name := ou.Name
	if name == "" {
		name = ou.OrgUnitPath
	}
	r, err := rs.NewResource(name, resourceTypeOrgUnit, id,
		rs.WithParentResourceID(parent),
		rs.WithDescription(ou.Description),
		rs.WithResourceProfile(map[string]interface{}{
			"org_unit_id":   id,
			"org_unit_path": ou.OrgUnitPath,
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("google-workspace: failed to create org unit resource %s: %w", id, err)
	}
	return r, nil
}

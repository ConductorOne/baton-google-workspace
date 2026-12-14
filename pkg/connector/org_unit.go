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

// organizationResourceType syncs one resource for the Google Workspace account (the
// customer): the scope of CUSTOMER role assignments and the parent of the top-level org
// units. Google stores an assignment on the root org unit as a CUSTOMER assignment, so the
// root org unit has no resource of its own.
type organizationResourceType struct {
	client     *gwclient.GoogleWorkspaceClient
	customerID string
}

func newOrganizationBuilder(client *gwclient.GoogleWorkspaceClient, customerID string) *organizationResourceType {
	return &organizationResourceType{client: client, customerID: customerID}
}

func (o *organizationResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return resourceTypeOrganization
}

func (o *organizationResourceType) List(ctx context.Context, _ *v2.ResourceId, _ rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	customerID, err := o.client.GetCustomerID(ctx, o.customerID)
	if err != nil {
		return nil, nil, err
	}
	r, err := organizationResource(customerID)
	if err != nil {
		return nil, nil, err
	}
	return []*v2.Resource{r}, nil, nil
}

func (o *organizationResourceType) Entitlements(_ context.Context, _ *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	return nil, nil, nil
}

func (o *organizationResourceType) Grants(_ context.Context, _ *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	return nil, nil, nil
}

// organizationResource builds the organization resource. Its ID is the immutable customer
// ID, never an alias such as my_customer, so it stays the same if the configuration changes.
func organizationResource(customerID string) (*v2.Resource, error) {
	r, err := rs.NewResource("Organization", resourceTypeOrganization, customerID)
	if err != nil {
		return nil, fmt.Errorf("google-workspace: failed to create organization resource: %w", err)
	}
	return r, nil
}

func organizationResourceID(customerID string) *v2.ResourceId {
	return &v2.ResourceId{ResourceType: resourceTypeOrganization.Id, Resource: customerID}
}

// orgUnitResourceType syncs the org units below the root.
type orgUnitResourceType struct {
	client     *gwclient.GoogleWorkspaceClient
	customerID string
}

func newOrgUnitBuilder(client *gwclient.GoogleWorkspaceClient, customerID string) *orgUnitResourceType {
	return &orgUnitResourceType{client: client, customerID: customerID}
}

func (o *orgUnitResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return resourceTypeOrgUnit
}

func (o *orgUnitResourceType) List(ctx context.Context, _ *v2.ResourceId, _ rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	customerID, err := o.client.GetCustomerID(ctx, o.customerID)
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

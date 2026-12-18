package connector

import (
	"context"
	"fmt"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
)

// organizationDescription says what the organization covers. Google has no separate root
// org unit for role assignments: one assigned on the root org unit (/) is stored as a
// CUSTOMER (whole organization) assignment, and orgunits.list leaves the root out.
const organizationDescription = "The Google Workspace organization (customer account). " +
	"It includes every organizational unit, and is what the top-level organizational unit (/) stands for in role assignments."

// organizationScopeName is how a role assignment binding names the organization scope.
const organizationScopeName = "whole organization"

// customerIDResolver returns the immutable customer ID (C0xxxxxxx) for the configured one,
// which may be an alias such as my_customer. Resource IDs use it so they stay the same if the
// configuration switches between the two; API calls use the configured value.
type customerIDResolver func(ctx context.Context) (string, error)

// organizationResourceType syncs the one resource for the Google Workspace account (the
// customer): the scope of CUSTOMER role assignments and the parent of the top-level org
// units.
type organizationResourceType struct {
	resolveCustomerID customerIDResolver
}

func newOrganizationBuilder(resolveCustomerID customerIDResolver) *organizationResourceType {
	return &organizationResourceType{resolveCustomerID: resolveCustomerID}
}

func (o *organizationResourceType) ResourceType(_ context.Context) *v2.ResourceType {
	return resourceTypeOrganization
}

func (o *organizationResourceType) List(ctx context.Context, _ *v2.ResourceId, _ rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	customerID, err := o.resolveCustomerID(ctx)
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
	r, err := rs.NewResource("Organization", resourceTypeOrganization, customerID,
		rs.WithDescription(organizationDescription))
	if err != nil {
		return nil, fmt.Errorf("google-workspace: failed to create organization resource: %w", err)
	}
	return r, nil
}

func organizationResourceID(customerID string) *v2.ResourceId {
	return &v2.ResourceId{ResourceType: resourceTypeOrganization.Id, Resource: customerID}
}

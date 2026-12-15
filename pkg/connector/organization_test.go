package connector

import (
	"context"
	"testing"

	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/stretchr/testify/require"
)

func TestOrganizationList_UsesImmutableCustomerID(t *testing.T) {
	o := newOrganizationBuilder(newTestScopedClient(t, newFakeDirectoryAPI()), testCustomerID)
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Equal(t, testRealCustomerID, res[0].GetId().GetResource(), "not the configured alias %s", testCustomerID)
	require.Equal(t, "Organization", res[0].GetDisplayName())
	require.Contains(t, res[0].GetDescription(), "top-level organizational unit (/)")
}

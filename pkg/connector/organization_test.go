package connector

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/conductorone/baton-sdk/pkg/pagination"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/stretchr/testify/require"
	admin "google.golang.org/api/admin/directory/v1"
)

func TestOrganizationList_UsesImmutableCustomerID(t *testing.T) {
	o := newOrganizationBuilder(lookupCustomerID(newTestScopedClient(t, newFakeDirectoryAPI())))
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Equal(t, testRealCustomerID, res[0].GetId().GetResource(), "not the configured alias %s", testCustomerID)
	require.Equal(t, "Organization", res[0].GetDisplayName())
	require.Contains(t, res[0].GetDescription(), "top-level organizational unit (/)")
}

func TestGetResolvedCustomerID_LooksUpOncePerConnector(t *testing.T) {
	api := newFakeDirectoryAPI()
	var assignments []*admin.RoleAssignment
	for i := 0; i < roleAssignmentsPerPage+1; i++ {
		assignments = append(assignments, scopedAssignment(int64(10000+i), scopableRoleID, testUserID, "user", fmt.Sprintf("ou%04d", i)))
	}
	api.roles = newFakeRoleAssignmentAPI(assignments...)
	client := newTestScopedClient(t, api)
	c := &GoogleWorkspace{customerID: testCustomerID, client: client}
	ctx := context.Background()

	for run := 0; run < 2; run++ {
		_, _, err := newOrganizationBuilder(c.getResolvedCustomerID).List(ctx, nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
		require.NoError(t, err)
		_, _, err = newOrgUnitBuilder(client, testCustomerID, c.getResolvedCustomerID).List(ctx, nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
		require.NoError(t, err)
		ra := newRoleAssignmentBuilder(client, testCustomerID, c.getResolvedCustomerID)
		pages, token := 0, ""
		for {
			_, results, err := ra.List(ctx, nil, rs.SyncOpAttrs{Session: newFakeSessionStore(), PageToken: pagination.Token{Token: token}})
			require.NoError(t, err)
			pages++
			if results == nil || results.NextPageToken == "" {
				break
			}
			token = results.NextPageToken
		}
		require.Greater(t, pages, 1, "role assignments must span several pages for this test")
	}
	require.Equal(t, int32(1), api.usersCalls.Load())
}

func TestGetResolvedCustomerID_ConcurrentFirstCalls_LookUpOnce(t *testing.T) {
	api := newFakeDirectoryAPI()
	c := &GoogleWorkspace{customerID: testCustomerID, client: newTestScopedClient(t, api)}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := c.getResolvedCustomerID(context.Background())
			require.NoError(t, err)
			require.Equal(t, testRealCustomerID, id)
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), api.usersCalls.Load())
}

func TestGetResolvedCustomerID_LookupError_IsNotCached(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.usersStatus = http.StatusInternalServerError
	c := &GoogleWorkspace{customerID: testCustomerID, client: newTestScopedClient(t, api)}
	_, err := c.getResolvedCustomerID(context.Background())
	require.ErrorContains(t, err, "google-workspace: failed to resolve customer ID")

	api.usersStatus = 0
	id, err := c.getResolvedCustomerID(context.Background())
	require.NoError(t, err)
	require.Equal(t, testRealCustomerID, id)
	require.Equal(t, int32(2), api.usersCalls.Load())
}

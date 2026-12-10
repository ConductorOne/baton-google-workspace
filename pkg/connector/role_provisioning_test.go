package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	sdkGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
	"github.com/stretchr/testify/require"
	admin "google.golang.org/api/admin/directory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

const (
	testCustomerID = "my_customer"
	testRoleID     = "8109553237360641"
	testUserID     = "111111111111111111111"
)

// fakeRoleAssignmentAPI is an in-memory stand-in for the Admin SDK roleassignments endpoints.
type fakeRoleAssignmentAPI struct {
	mu          sync.Mutex
	assignments map[int64]*admin.RoleAssignment
	nextID      int64
	deleted     []string
	listCalls   int
	// forceConflict makes every insert return 409, to reach the Grant path where the lookup
	// finds no CUSTOMER-scoped assignment.
	forceConflict bool
	// listStatus, when set, makes every list call fail with that HTTP status.
	listStatus int
	// listQueries records the roleId/userKey query of each list call.
	listQueries []string
}

func newFakeRoleAssignmentAPI(assignments ...*admin.RoleAssignment) *fakeRoleAssignmentAPI {
	f := &fakeRoleAssignmentAPI{assignments: map[int64]*admin.RoleAssignment{}, nextID: 900}
	for _, a := range assignments {
		f.assignments[a.RoleAssignmentId] = a
	}
	return f
}

func writeGoogleError(w http.ResponseWriter, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"code": code, "message": http.StatusText(code)},
	})
}

func (f *fakeRoleAssignmentAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	const prefix = "/admin/directory/v1/customer/" + testCustomerID + "/roleassignments"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		writeGoogleError(w, http.StatusNotFound)
		return
	}
	rest := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, prefix), "/")

	switch {
	case r.Method == http.MethodGet && rest == "":
		f.listCalls++
		roleID := r.URL.Query().Get("roleId")
		userKey := r.URL.Query().Get("userKey")
		f.listQueries = append(f.listQueries, "roleId="+roleID+"&userKey="+userKey)
		if f.listStatus != 0 {
			writeGoogleError(w, f.listStatus)
			return
		}
		if roleID != "" && userKey != "" {
			// The real API refuses this combination.
			writeGoogleError(w, http.StatusForbidden)
			return
		}
		var items []*admin.RoleAssignment
		for _, a := range f.assignments {
			if roleID != "" && strconv.FormatInt(a.RoleId, 10) != roleID {
				continue
			}
			if userKey != "" && a.AssignedTo != userKey {
				continue
			}
			items = append(items, a)
		}
		_ = json.NewEncoder(w).Encode(&admin.RoleAssignments{Items: items})

	case r.Method == http.MethodPost && rest == "":
		var in admin.RoleAssignment
		_ = json.NewDecoder(r.Body).Decode(&in)
		if f.forceConflict {
			writeGoogleError(w, http.StatusConflict)
			return
		}
		// Like Google: only a second CUSTOMER-scoped assignment conflicts; org-unit
		// assignments of the same role don't block one.
		for _, a := range f.assignments {
			if a.RoleId == in.RoleId && a.AssignedTo == in.AssignedTo && a.ScopeType == "CUSTOMER" && in.ScopeType == "CUSTOMER" {
				writeGoogleError(w, http.StatusConflict)
				return
			}
		}
		f.nextID++
		in.RoleAssignmentId = f.nextID
		f.assignments[in.RoleAssignmentId] = &in
		_ = json.NewEncoder(w).Encode(&in)

	case r.Method == http.MethodDelete && rest != "":
		id, err := strconv.ParseInt(rest, 10, 64)
		if err != nil {
			writeGoogleError(w, http.StatusNotFound)
			return
		}
		if _, ok := f.assignments[id]; !ok {
			writeGoogleError(w, http.StatusNotFound)
			return
		}
		delete(f.assignments, id)
		f.deleted = append(f.deleted, rest)
		w.WriteHeader(http.StatusNoContent)

	default:
		writeGoogleError(w, http.StatusMethodNotAllowed)
	}
}

func newTestRoleResourceType(t *testing.T, api *fakeRoleAssignmentAPI) *roleResourceType {
	t.Helper()
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	dir := newTestDirectoryService(t, server.URL, server.Client())
	return &roleResourceType{
		resourceType: resourceTypeRole,
		client:       &gwclient.GoogleWorkspaceClient{RoleProvisioningService: dir},
		customerId:   testCustomerID,
	}
}

func userAssignment(id int64, scope string) *admin.RoleAssignment {
	roleID, _ := strconv.ParseInt(testRoleID, 10, 64)
	return &admin.RoleAssignment{
		RoleAssignmentId: id,
		RoleId:           roleID,
		AssignedTo:       testUserID,
		AssigneeType:     "user",
		ScopeType:        scope,
	}
}

func testRoleEntitlement() *v2.Entitlement {
	return &v2.Entitlement{
		Id:       "role:" + testRoleID + ":member",
		Resource: &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: testRoleID}},
	}
}

func testUserPrincipal() *v2.Resource {
	return &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeUser.Id, Resource: testUserID}}
}

func testRoleGrant(id string) *v2.Grant {
	return &v2.Grant{Id: id, Entitlement: testRoleEntitlement(), Principal: testUserPrincipal()}
}

// The placeholders C1 sends when it has no ConnectorGrantId on file: empty, the SDK sentinel,
// and the random KSUID the direct connector-action path mints.
var placeholderGrantIDs = map[string]string{
	"empty":    "",
	"sentinel": sdkGrant.UnknownGrantId,
	"ksuid":    "3GVXXpn3Vgo9sCNkpYh8Xoot8hI",
}

func TestRoleRevoke_PlaceholderGrantID_DeletesAssignmentFoundByRoleAndUser(t *testing.T) {
	for name, grantID := range placeholderGrantIDs {
		t.Run(name, func(t *testing.T) {
			api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"))
			o := newTestRoleResourceType(t, api)

			annos, err := o.Revoke(context.Background(), testRoleGrant(grantID))
			require.NoError(t, err)
			require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}), "a revoke that deleted the assignment must not report it as already revoked")
			require.Equal(t, []string{"501"}, api.deleted)
			require.Empty(t, api.assignments)
			require.Equal(t, []string{"roleId=&userKey=" + testUserID}, api.listQueries)
		})
	}
}

func TestRoleRevoke_PlaceholderGrantID_NoAssignment_ReportsAlreadyRevoked(t *testing.T) {
	for name, grantID := range placeholderGrantIDs {
		t.Run(name, func(t *testing.T) {
			api := newFakeRoleAssignmentAPI()
			o := newTestRoleResourceType(t, api)

			annos, err := o.Revoke(context.Background(), testRoleGrant(grantID))
			require.NoError(t, err)
			require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
			require.Empty(t, api.deleted)
		})
	}
}

func TestRoleRevoke_PlaceholderGrantID_SingleOrgUnitAssignment_IsDeleted(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(502, "ORG_UNIT"))
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Equal(t, []string{"502"}, api.deleted)
}

func TestRoleRevoke_PlaceholderGrantID_SeveralAssignments_DeletesOnlyCustomerScoped(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"), userAssignment(502, "ORG_UNIT"), userAssignment(503, "ORG_UNIT"))
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Equal(t, []string{"501"}, api.deleted)
	require.Contains(t, api.assignments, int64(502))
	require.Contains(t, api.assignments, int64(503))
}

func TestRoleRevoke_PlaceholderGrantID_SeveralOrgUnitAssignments_IsAnError(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(502, "ORG_UNIT"), userAssignment(503, "ORG_UNIT"))
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "502 (ORG_UNIT)")
	require.Contains(t, err.Error(), "503 (ORG_UNIT)")
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.deleted, "an ambiguous revoke must not delete anything")
}

func TestRoleRevoke_PlaceholderGrantID_LeavesOtherRolesAlone(t *testing.T) {
	other := userAssignment(701, "CUSTOMER")
	other.RoleId = 42
	api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"), other)
	o := newTestRoleResourceType(t, api)

	_, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.Equal(t, []string{"501"}, api.deleted)
	require.Contains(t, api.assignments, int64(701))
}

func TestRoleRevoke_PlaceholderGrantID_LeavesGroupAssignmentAlone(t *testing.T) {
	group := userAssignment(601, "CUSTOMER")
	group.AssigneeType = "group"
	api := newFakeRoleAssignmentAPI(group)
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.deleted)
	require.Len(t, api.assignments, 1)
}

func TestRoleRevoke_RealGrantID_DeletesByIDWithoutLookup(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"))
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant("501"))
	require.NoError(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Equal(t, []string{"501"}, api.deleted)
	require.Zero(t, api.listCalls, "a real assignment ID must take the delete-by-ID path")
}

func TestRoleRevoke_RealGrantIDNotFound_ReportsAlreadyRevokedWithoutLookup(t *testing.T) {
	// The recorded assignment 501 is gone. Another assignment of the role is not the target.
	api := newFakeRoleAssignmentAPI(userAssignment(777, "ORG_UNIT"))
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant("501"))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.deleted)
	require.Zero(t, api.listCalls)
	require.Contains(t, api.assignments, int64(777))
}

func TestRoleRevoke_LookupError_IsReturned(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeGoogleError(w, http.StatusInternalServerError)
	}))
	defer server.Close()
	o := &roleResourceType{
		resourceType: resourceTypeRole,
		client:       &gwclient.GoogleWorkspaceClient{RoleProvisioningService: newTestDirectoryService(t, server.URL, server.Client())},
		customerId:   testCustomerID,
	}

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.Error(t, err, "a failed lookup must not be reported as a successful revoke")
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
}

func TestRoleGrant_New_ReturnsAssignmentID(t *testing.T) {
	api := newFakeRoleAssignmentAPI()
	o := newTestRoleResourceType(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), testRoleEntitlement())
	require.NoError(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Len(t, grants, 1)
	require.Equal(t, "901", grants[0].GetId())
}

func TestRoleGrant_OnlyOrgUnitAssignments_CreatesCustomerAssignment(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(502, "ORG_UNIT"))
	o := newTestRoleResourceType(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), testRoleEntitlement())
	require.NoError(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Len(t, grants, 1)
	require.Equal(t, "901", grants[0].GetId())
	require.Equal(t, "CUSTOMER", api.assignments[901].ScopeType)
}

func TestRoleGrant_ConflictWithoutCustomerAssignment_ReturnsNoGrant(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(502, "ORG_UNIT"))
	api.forceConflict = true
	o := newTestRoleResourceType(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), testRoleEntitlement())
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Empty(t, grants, "an org-unit assignment is not the one Grant made and must not be recorded as its ID")
}

func TestRoleGrant_ConflictAndLookupFails_SucceedsWithoutGrant(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"))
	api.listStatus = http.StatusInternalServerError
	o := newTestRoleResourceType(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), testRoleEntitlement())
	require.NoError(t, err, "the user holds the role, so a failed ID lookup must not fail the grant")
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Empty(t, grants)
	require.Equal(t, 1, api.listCalls)
}

func TestRoleGrant_AlreadyAssigned_ReturnsExistingAssignmentID(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(502, "ORG_UNIT"), userAssignment(501, "CUSTOMER"))
	o := newTestRoleResourceType(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), testRoleEntitlement())
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Len(t, grants, 1)
	require.Equal(t, "501", grants[0].GetId(), "the customer-scope assignment is the one Grant would have created")
	require.Equal(t, testUserID, grants[0].GetPrincipal().GetId().GetResource())
}

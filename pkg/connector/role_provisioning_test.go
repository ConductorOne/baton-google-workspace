package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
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
	// listStatus, when set, makes every list call fail with that HTTP status.
	listStatus int
	// listMessage, when set with listStatus, is the error message list calls return.
	listMessage string
	// listQueries records the roleId/userKey query of each list call.
	listQueries []string
	// listMaxResults records the maxResults of each list call.
	listMaxResults []string
	// insertStatus, when set, makes every insert fail with that HTTP status.
	insertStatus int
	// customerOnlyRoles are rejected at org-unit scope with 412, like a role holding a
	// privilege that can't be scoped to an org unit.
	customerOnlyRoles map[int64]bool
}

func newFakeRoleAssignmentAPI(assignments ...*admin.RoleAssignment) *fakeRoleAssignmentAPI {
	f := &fakeRoleAssignmentAPI{assignments: map[int64]*admin.RoleAssignment{}, nextID: 900}
	for _, a := range assignments {
		f.assignments[a.RoleAssignmentId] = a
	}
	return f
}

func writeGoogleError(w http.ResponseWriter, code int) {
	writeGoogleErrorMessage(w, code, http.StatusText(code))
}

func writeGoogleErrorMessage(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"code": code, "message": message},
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
		roleID := r.URL.Query().Get("roleId")
		userKey := r.URL.Query().Get("userKey")
		f.listQueries = append(f.listQueries, "roleId="+roleID+"&userKey="+userKey)
		if f.listStatus != 0 {
			msg := f.listMessage
			if msg == "" {
				msg = http.StatusText(f.listStatus)
			}
			writeGoogleErrorMessage(w, f.listStatus, msg)
			return
		}
		if roleID != "" && userKey != "" {
			// The real API refuses this combination.
			writeGoogleError(w, http.StatusForbidden)
			return
		}
		f.listMaxResults = append(f.listMaxResults, r.URL.Query().Get("maxResults"))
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
		// Page like Google: maxResults per page, in a stable order.
		sort.Slice(items, func(i, j int) bool { return items[i].RoleAssignmentId < items[j].RoleAssignmentId })
		resp := &admin.RoleAssignments{}
		start, _ := strconv.Atoi(r.URL.Query().Get("pageToken"))
		size, _ := strconv.Atoi(r.URL.Query().Get("maxResults"))
		if size <= 0 {
			size = len(items) + 1
		}
		end := min(len(items), start+size)
		if start < end {
			resp.Items = items[start:end]
		}
		if end < len(items) {
			resp.NextPageToken = strconv.Itoa(end)
		}
		_ = json.NewEncoder(w).Encode(resp)

	case r.Method == http.MethodPost && rest == "":
		var in admin.RoleAssignment
		_ = json.NewDecoder(r.Body).Decode(&in)
		if f.insertStatus != 0 {
			writeGoogleError(w, f.insertStatus)
			return
		}
		if in.ScopeType == "ORG_UNIT" && f.customerOnlyRoles[in.RoleId] {
			writeGoogleError(w, http.StatusPreconditionFailed)
			return
		}
		// Like Google: one assignment per user, role and scope. Assignments of the same role
		// at other scopes don't block one.
		for _, a := range f.assignments {
			if a.RoleId == in.RoleId && a.AssignedTo == in.AssignedTo && a.ScopeType == in.ScopeType && a.OrgUnitId == in.OrgUnitId {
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

// The grant IDs Revoke can receive. It ignores all of them and goes by role and user: C1 may
// have no ID on file (empty, the SDK sentinel, or the random KSUID the direct connector-action
// path mints), or hold the ID of whichever assignment of the role was synced last, which can be
// an org-unit one or one that no longer exists.
var revokeGrantIDs = map[string]string{
	"empty":                 "",
	"sentinel":              sdkGrant.UnknownGrantId,
	"ksuid":                 "3GVXXpn3Vgo9sCNkpYh8Xoot8hI",
	"customer id":           "501",
	"org-unit id":           "502",
	"deleted assignment id": "999",
}

func TestRoleRevoke_DeletesOnlyTheCustomerAssignment_WhateverTheGrantID(t *testing.T) {
	for name, grantID := range revokeGrantIDs {
		t.Run(name, func(t *testing.T) {
			api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"), userAssignment(502, "ORG_UNIT"))
			o := newTestRoleResourceType(t, api)

			annos, err := o.Revoke(context.Background(), testRoleGrant(grantID))
			require.NoError(t, err)
			require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}), "a revoke that deleted the assignment must not report it as already revoked")
			require.Equal(t, []string{"501"}, api.deleted)
			require.Contains(t, api.assignments, int64(502), "org-unit assignments are not Revoke's to remove")
			require.Equal(t, []string{"roleId=&userKey=" + testUserID}, api.listQueries)
		})
	}
}

func TestRoleRevoke_NoAssignment_ReportsAlreadyRevoked(t *testing.T) {
	for name, grantID := range revokeGrantIDs {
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

func TestRoleRevoke_OnlyOrgUnitAssignments_IsAnError(t *testing.T) {
	cases := map[string][]*admin.RoleAssignment{
		"one":     {userAssignment(502, "ORG_UNIT")},
		"several": {userAssignment(502, "ORG_UNIT"), userAssignment(503, "ORG_UNIT")},
	}
	for name, assignments := range cases {
		for idName, grantID := range map[string]string{"sentinel": sdkGrant.UnknownGrantId, "org-unit id": "502"} {
			t.Run(name+"/"+idName, func(t *testing.T) {
				api := newFakeRoleAssignmentAPI(assignments...)
				o := newTestRoleResourceType(t, api)

				annos, err := o.Revoke(context.Background(), testRoleGrant(grantID))
				require.Error(t, err)
				require.Equal(t, codes.FailedPrecondition, status.Code(err))
				for _, a := range assignments {
					require.Contains(t, err.Error(), strconv.FormatInt(a.RoleAssignmentId, 10)+" (ORG_UNIT)")
				}
				require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
				require.Empty(t, api.deleted, "Revoke must not delete an org-unit assignment")
			})
		}
	}
}

func TestRoleRevoke_LeavesOtherRolesAlone(t *testing.T) {
	other := userAssignment(701, "CUSTOMER")
	other.RoleId = 42
	api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"), other)
	o := newTestRoleResourceType(t, api)

	_, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.Equal(t, []string{"501"}, api.deleted)
	require.Contains(t, api.assignments, int64(701))
}

func TestRoleRevoke_LeavesGroupAssignmentAlone(t *testing.T) {
	group := userAssignment(601, "CUSTOMER")
	group.AssigneeType = "group"
	api := newFakeRoleAssignmentAPI(group)
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant("601"))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.deleted)
	require.Len(t, api.assignments, 1)
}

func TestRoleRevoke_LookupError_IsReturned(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(501, "CUSTOMER"))
	api.listStatus = http.StatusInternalServerError
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant("501"))
	require.Error(t, err, "a failed lookup must not be reported as a successful revoke")
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.deleted)
	require.Len(t, api.listQueries, 1)
}

func TestRoleRevoke_UnknownUserID_ReportsAlreadyRevoked(t *testing.T) {
	// Google answers a lookup for a user ID it doesn't recognize with 400 "Invalid User Id".
	api := newFakeRoleAssignmentAPI()
	api.listStatus = http.StatusBadRequest
	api.listMessage = "Invalid User Id"
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.deleted)
}

func TestRoleRevoke_OtherBadRequest_IsReturned(t *testing.T) {
	api := newFakeRoleAssignmentAPI()
	api.listStatus = http.StatusBadRequest
	api.listMessage = "Invalid Input"
	o := newTestRoleResourceType(t, api)

	annos, err := o.Revoke(context.Background(), testRoleGrant(sdkGrant.UnknownGrantId))
	require.Error(t, err, "only an unknown user ID may turn a failed lookup into success")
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

func TestRoleGrant_AlreadyAssigned_ReportsAlreadyExistsWithoutLookup(t *testing.T) {
	api := newFakeRoleAssignmentAPI(userAssignment(502, "ORG_UNIT"), userAssignment(501, "CUSTOMER"))
	o := newTestRoleResourceType(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), testRoleEntitlement())
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Empty(t, grants)
	require.Empty(t, api.listQueries, "Revoke doesn't need the assignment ID, so Grant doesn't look it up")
	require.Len(t, api.assignments, 2)
}

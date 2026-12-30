package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	sdkGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/types/sessions"
	"github.com/stretchr/testify/require"
	admin "google.golang.org/api/admin/directory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

const (
	testRealCustomerID = "C0test123"
	scopableRoleID     = int64(1001)
	customerOnlyRoleID = int64(1002)
	superAdminRoleID   = int64(1003)
	testOrgUnitA       = "03phaaaa"
	testOrgUnitB       = "03phbbbb"
)

// fakeDirectoryAPI serves the directory endpoints role assignment bindings read, and hands role
// assignments to fakeRoleAssignmentAPI.
type fakeDirectoryAPI struct {
	// mu guards rolePages, which a test may change between List calls.
	mu          sync.Mutex
	roles       *fakeRoleAssignmentAPI
	rolePages   [][]*admin.Role
	orgUnits    []*admin.OrgUnit
	usersStatus int
	usersCalls  atomic.Int32
}

func (f *fakeDirectoryAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const customerPrefix = "/admin/directory/v1/customer/" + testCustomerID
	path := r.URL.Path
	switch {
	case strings.HasPrefix(path, customerPrefix+"/roleassignments"):
		f.roles.ServeHTTP(w, r)
	case strings.HasPrefix(path, customerPrefix+"/roles/"):
		f.mu.Lock()
		defer f.mu.Unlock()
		id := strings.TrimPrefix(path, customerPrefix+"/roles/")
		for _, page := range f.rolePages {
			for _, role := range page {
				if strconv.FormatInt(role.RoleId, 10) == id {
					_ = json.NewEncoder(w).Encode(role)
					return
				}
			}
		}
		writeGoogleError(w, http.StatusNotFound)
	case path == customerPrefix+"/roles":
		f.mu.Lock()
		defer f.mu.Unlock()
		page := 0
		if tok := r.URL.Query().Get("pageToken"); tok != "" {
			page, _ = strconv.Atoi(tok)
		}
		resp := &admin.Roles{}
		if page < len(f.rolePages) {
			resp.Items = f.rolePages[page]
		}
		if page+1 < len(f.rolePages) {
			resp.NextPageToken = strconv.Itoa(page + 1)
		}
		_ = json.NewEncoder(w).Encode(resp)
	case path == customerPrefix+"/orgunits":
		if r.URL.Query().Get("type") != "ALL" {
			writeGoogleError(w, http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(&admin.OrgUnits{OrganizationUnits: f.orgUnits})
	case path == "/admin/directory/v1/users":
		f.usersCalls.Add(1)
		if f.usersStatus != 0 {
			writeGoogleError(w, f.usersStatus)
			return
		}
		_ = json.NewEncoder(w).Encode(&admin.Users{Users: []*admin.User{{CustomerId: testRealCustomerID}}})
	default:
		writeGoogleError(w, http.StatusNotFound)
	}
}

func newFakeDirectoryAPI(assignments ...*admin.RoleAssignment) *fakeDirectoryAPI {
	return &fakeDirectoryAPI{
		roles: newFakeRoleAssignmentAPI(assignments...),
		rolePages: [][]*admin.Role{{
			{RoleId: scopableRoleID, RoleName: "Help Desk", RolePrivileges: []*admin.RoleRolePrivileges{{ServiceId: "svc", PrivilegeName: "USERS_RETRIEVE"}}},
			{RoleId: customerOnlyRoleID, RoleName: "Groups Reader", RolePrivileges: []*admin.RoleRolePrivileges{{ServiceId: "svc", PrivilegeName: "GROUPS_RETRIEVE"}}},
			{RoleId: superAdminRoleID, RoleName: "Super Admin", IsSuperAdminRole: true},
		}},
		orgUnits: []*admin.OrgUnit{
			{OrgUnitId: "id:" + testOrgUnitA, Name: "Sales", OrgUnitPath: "/Sales", ParentOrgUnitId: "id:03phroot", ParentOrgUnitPath: "/"},
			{OrgUnitId: "id:" + testOrgUnitB, Name: "EMEA", OrgUnitPath: "/Sales/EMEA", ParentOrgUnitId: "id:" + testOrgUnitA, ParentOrgUnitPath: "/Sales"},
		},
	}
}

func newTestScopedClient(t *testing.T, api *fakeDirectoryAPI) *gwclient.GoogleWorkspaceClient {
	t.Helper()
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	dir := newTestDirectoryService(t, server.URL, server.Client())
	return &gwclient.GoogleWorkspaceClient{
		RoleService:             dir,
		RoleProvisioningService: dir,
		OrgUnitService:          dir,
		UserService:             dir,
	}
}

// lookupCustomerID resolves the customer ID on every call, without the connector's cache.
func lookupCustomerID(client *gwclient.GoogleWorkspaceClient) customerIDResolver {
	return func(ctx context.Context) (string, error) {
		return client.GetCustomerID(ctx, testCustomerID)
	}
}

func newTestRoleAssignmentBuilder(t *testing.T, api *fakeDirectoryAPI) *roleAssignmentResourceType {
	t.Helper()
	client := newTestScopedClient(t, api)
	return newRoleAssignmentBuilder(client, testCustomerID, lookupCustomerID(client))
}

func newTestOrgUnitBuilder(t *testing.T, api *fakeDirectoryAPI) *orgUnitResourceType {
	t.Helper()
	client := newTestScopedClient(t, api)
	return newOrgUnitBuilder(client, testCustomerID, lookupCustomerID(client))
}

func scopedAssignment(id, roleID int64, assignee, assigneeType, orgUnitID string) *admin.RoleAssignment {
	a := &admin.RoleAssignment{RoleAssignmentId: id, RoleId: roleID, AssignedTo: assignee, AssigneeType: assigneeType, ScopeType: "CUSTOMER"}
	if orgUnitID != "" {
		a.ScopeType = "ORG_UNIT"
		a.OrgUnitId = orgUnitID
	}
	return a
}

func roleAssignmentResourceForTest(t *testing.T, id string) *v2.Resource {
	t.Helper()
	r, err := rs.NewResource(id, resourceTypeRoleAssignment, id)
	require.NoError(t, err)
	return r
}

func scopedEntitlement(t *testing.T, id string) *v2.Entitlement {
	t.Helper()
	return &v2.Entitlement{Id: "role_assignment:" + id + ":assigned", Resource: roleAssignmentResourceForTest(t, id)}
}

func scopedGrant(t *testing.T, id, grantID string) *v2.Grant {
	t.Helper()
	return &v2.Grant{Id: grantID, Entitlement: scopedEntitlement(t, id), Principal: testUserPrincipal()}
}

func listAll(t *testing.T, o *roleAssignmentResourceType) [][]*v2.Resource {
	t.Helper()
	var pages [][]*v2.Resource
	token := ""
	for i := 0; i < 100; i++ {
		res, results, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore(), PageToken: pagination.Token{Token: token}})
		require.NoError(t, err)
		pages = append(pages, res)
		if results == nil || results.NextPageToken == "" {
			return pages
		}
		token = results.NextPageToken
	}
	t.Fatal("List did not finish")
	return nil
}

func TestRoleAssignmentID_RoundTrip(t *testing.T) {
	for _, s := range []roleScope{{roleID: "1001"}, {roleID: "1001", orgUnitID: testOrgUnitA}} {
		got, err := parseRoleAssignmentID(s.resourceID(testRealCustomerID), testRealCustomerID)
		require.NoError(t, err)
		require.Equal(t, s, got)
	}
	require.Equal(t, "1001-"+testRealCustomerID, roleScope{roleID: "1001"}.resourceID(testRealCustomerID))
	require.Equal(t, "1001-"+testOrgUnitA, roleScope{roleID: "1001", orgUnitID: testOrgUnitA}.resourceID(testRealCustomerID))

	for _, bad := range []string{"", "1001", "1001-", "-" + testRealCustomerID, "1001:organization"} {
		_, err := parseRoleAssignmentID(bad, testRealCustomerID)
		require.Error(t, err, bad)
		require.Equal(t, codes.InvalidArgument, status.Code(err), bad)
	}
}

func TestRoleAssignmentList_EmitsOnlyBindingsWithAssignments(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, "222", "user", testOrgUnitB),
		scopedAssignment(13, scopableRoleID, "grp1", "group", testOrgUnitB),
		scopedAssignment(14, customerOnlyRoleID, "333", "user", ""),
	)
	o := newTestRoleAssignmentBuilder(t, api)
	pages := listAll(t, o)
	require.Len(t, pages, 1)

	var ids []string
	byID := map[string]*v2.Resource{}
	for _, r := range pages[0] {
		ids = append(ids, r.GetId().GetResource())
		byID[r.GetId().GetResource()] = r
	}
	require.Equal(t, []string{"1001-" + testRealCustomerID, "1001-" + testOrgUnitB, "1002-" + testRealCustomerID}, ids,
		"one binding per role and scope held, organization first; none for unheld scopes or the unassigned Super Admin")

	org := byID["1001-"+testRealCustomerID]
	trait, err := rs.GetScopeBindingTrait(org)
	require.NoError(t, err)
	requireResourceID(t, &v2.ResourceId{ResourceType: "role", Resource: "1001"}, trait.GetRoleId())
	requireResourceID(t, &v2.ResourceId{ResourceType: "organization", Resource: testRealCustomerID}, trait.GetScopeResourceId())
	requireResourceID(t, trait.GetScopeResourceId(), org.GetParentResourceId())
	require.Equal(t, "Help Desk (whole organization)", org.GetDisplayName())

	ou := byID["1001-"+testOrgUnitB]
	trait, err = rs.GetScopeBindingTrait(ou)
	require.NoError(t, err)
	requireResourceID(t, &v2.ResourceId{ResourceType: "org_unit", Resource: testOrgUnitB}, trait.GetScopeResourceId())
	require.Equal(t, "Help Desk (/Sales/EMEA)", ou.GetDisplayName())
}

// C1 provisions a role at a scope that has no synced binding by building the binding itself,
// with resource ID <role resource ID>-<scope resource ID>, and reuses a synced binding only when
// that ID or its "assigned" entitlement ID matches.
func TestRoleAssignmentList_BindingIDsMatchTheIDsC1Builds(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, testUserID, "user", testOrgUnitB),
	)
	o := newTestRoleAssignmentBuilder(t, api)
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, res, 2)
	for _, r := range res {
		trait, err := rs.GetScopeBindingTrait(r)
		require.NoError(t, err)
		c1ID := trait.GetRoleId().GetResource() + "-" + trait.GetScopeResourceId().GetResource()
		require.Equal(t, c1ID, r.GetId().GetResource())

		ents, _, err := o.Entitlements(context.Background(), r, rs.SyncOpAttrs{Session: newFakeSessionStore()})
		require.NoError(t, err)
		require.Equal(t, "role_assignment:"+c1ID+":assigned", ents[0].GetId())
	}
}

// Without the trait, the scope comes from the resource ID: the customer ID is the
// organization, anything else an org unit.
func TestBindingScope_WithoutTrait_ParsesTheResourceID(t *testing.T) {
	o := newTestRoleAssignmentBuilder(t, newFakeDirectoryAPI())
	got, err := o.bindingScope(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testRealCustomerID))
	require.NoError(t, err)
	require.Equal(t, roleScope{roleID: "1001"}, got)
	got, err = o.bindingScope(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testOrgUnitA))
	require.NoError(t, err)
	require.Equal(t, roleScope{roleID: "1001", orgUnitID: testOrgUnitA}, got)
}

func TestRoleAssignmentList_CachesAssignmentsForGrants(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, "222", "user", testOrgUnitA),
	)
	o := newTestRoleAssignmentBuilder(t, api)
	ss := newFakeSessionStore()
	attrs := rs.SyncOpAttrs{Session: ss}
	res, _, err := o.List(context.Background(), nil, attrs)
	require.NoError(t, err)
	require.Len(t, res, 2)
	calls := len(api.roles.listQueries)
	require.Equal(t, 0, ss.reads, "List only writes the cache")
	require.Equal(t, 1, ss.writes, "one write per role with assignments; the 2 roles without any write nothing")

	for _, r := range res {
		grants, _, err := o.Grants(context.Background(), r, attrs)
		require.NoError(t, err)
		require.Len(t, grants, 1)
	}
	require.Equal(t, calls, len(api.roles.listQueries), "Grants must read the assignments List cached")
	require.Equal(t, len(res), ss.reads, "one session read per binding")
	require.Equal(t, 1, ss.writes, "Grants must not rewrite the cache")
}

func TestRoleAssignmentGrants_BindingNotInCache_ListsRoleAgain(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newTestRoleAssignmentBuilder(t, api)
	attrs := rs.SyncOpAttrs{Session: newFakeSessionStore()}
	_, _, err := o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testRealCustomerID), attrs)
	require.NoError(t, err)
	require.Equal(t, 1, len(api.roles.listQueries))

	grants, _, err := o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-03phnone"), attrs)
	require.NoError(t, err)
	require.Empty(t, grants, "a scope the role isn't held at has no grants")
	require.Equal(t, 2, len(api.roles.listQueries), "List never emits such a binding, so a cache miss lists the role again")
}

func TestRoleAssignmentList_OrgUnitMissingFromList_KeepsBinding(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", "03phgone"))
	o := newTestRoleAssignmentBuilder(t, api)
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Equal(t, "1001-03phgone", res[0].GetId().GetResource())
	require.Equal(t, "Help Desk (org unit 03phgone)", res[0].GetDisplayName())
}

func TestRoleAssignmentList_PagesAcrossRolePagesAndSplitsLargePagesBetweenRoles(t *testing.T) {
	api := newFakeDirectoryAPI()
	first := api.rolePages[0][0]
	second := &admin.Role{RoleId: 1004, RoleName: "User Admin"}
	api.rolePages = [][]*admin.Role{{first, second}, {api.rolePages[0][1]}}
	var assignments []*admin.RoleAssignment
	for i := 0; i < roleAssignmentsPerPage; i++ {
		ou := fmt.Sprintf("ou%04d", i)
		assignments = append(assignments,
			scopedAssignment(int64(10000+i), first.RoleId, testUserID, "user", ou),
			scopedAssignment(int64(20000+i), second.RoleId, testUserID, "user", ou))
	}
	assignments = append(assignments, scopedAssignment(30000, customerOnlyRoleID, testUserID, "user", ""))
	api.roles = newFakeRoleAssignmentAPI(assignments...)
	o := newTestRoleAssignmentBuilder(t, api)

	pages := listAll(t, o)
	require.Len(t, pages, 3, "each role with a full page of bindings fills a page; the second roles page is its own page")
	require.Len(t, pages[0], roleAssignmentsPerPage)
	require.Len(t, pages[1], roleAssignmentsPerPage)
	require.Len(t, pages[2], 1)
	require.Equal(t, "1001-ou0000", pages[0][0].GetId().GetResource())
	require.Equal(t, "1004-ou0000", pages[1][0].GetId().GetResource())
	require.Equal(t, "1002-"+testRealCustomerID, pages[2][0].GetId().GetResource())
}

func TestRoleAssignmentList_SplitsARolesPageAfterRolesPerListPage(t *testing.T) {
	api := newFakeDirectoryAPI()
	var roles []*admin.Role
	var assignments []*admin.RoleAssignment
	for i := 0; i < rolesPerListPage+3; i++ {
		id := int64(5000 + i)
		roles = append(roles, &admin.Role{RoleId: id, RoleName: fmt.Sprintf("Role %d", i)})
		assignments = append(assignments, scopedAssignment(int64(60000+i), id, testUserID, "user", ""))
	}
	api.rolePages = [][]*admin.Role{roles}
	api.roles = newFakeRoleAssignmentAPI(assignments...)
	o := newTestRoleAssignmentBuilder(t, api)

	pages := listAll(t, o)
	require.Len(t, pages, 2, "one roles page is split once it has listed rolesPerListPage roles")
	require.Len(t, pages[0], rolesPerListPage)
	require.Len(t, pages[1], 3)
	require.Equal(t, "5000-"+testRealCustomerID, pages[0][0].GetId().GetResource())
	require.Equal(t, fmt.Sprintf("%d-%s", 5000+rolesPerListPage, testRealCustomerID), pages[1][0].GetId().GetResource())
}

// A role's assignments come in pages of 200, the API maximum, and every page is read.
func TestRoleAssignmentList_ReadsEveryAssignmentsPageOfARole(t *testing.T) {
	api := newFakeDirectoryAPI()
	var assignments []*admin.RoleAssignment
	for i := 0; i < 450; i++ {
		ou := ""
		if i%2 == 1 {
			ou = testOrgUnitA
		}
		assignments = append(assignments, scopedAssignment(int64(1+i), scopableRoleID, fmt.Sprintf("user%03d", i), "user", ou))
	}
	api.roles = newFakeRoleAssignmentAPI(assignments...)
	api.rolePages = [][]*admin.Role{{api.rolePages[0][0]}}
	o := newTestRoleAssignmentBuilder(t, api)
	ss := newFakeSessionStore()
	attrs := rs.SyncOpAttrs{Session: ss}

	res, _, err := o.List(context.Background(), nil, attrs)
	require.NoError(t, err)
	require.Len(t, res, 2)
	require.Equal(t, []string{"200", "200", "200"}, api.roles.listMaxResults, "450 assignments take three pages of 200")

	org, _, err := o.Grants(context.Background(), res[0], attrs)
	require.NoError(t, err)
	ou, _, err := o.Grants(context.Background(), res[1], attrs)
	require.NoError(t, err)
	require.Len(t, org, 225)
	require.Len(t, ou, 225)
}

// List reads the roles page again on every call. A role created at the front of the page
// between calls must not make List skip or repeat a role.
func TestRoleAssignmentList_RoleAddedMidSync_SkipsNoRole(t *testing.T) {
	api := newFakeDirectoryAPI()
	var roles []*admin.Role
	var assignments []*admin.RoleAssignment
	for i := 0; i < rolesPerListPage+3; i++ {
		id := int64(5000 + i)
		roles = append(roles, &admin.Role{RoleId: id, RoleName: fmt.Sprintf("Role %d", i)})
		assignments = append(assignments, scopedAssignment(int64(60000+i), id, testUserID, "user", ""))
	}
	api.rolePages = [][]*admin.Role{roles}
	api.roles = newFakeRoleAssignmentAPI(assignments...)
	o := newTestRoleAssignmentBuilder(t, api)

	first, results, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, first, rolesPerListPage)

	api.mu.Lock()
	api.rolePages = [][]*admin.Role{append([]*admin.Role{{RoleId: 4999, RoleName: "New role"}}, roles...)}
	api.mu.Unlock()

	second, results, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore(), PageToken: pagination.Token{Token: results.NextPageToken}})
	require.NoError(t, err)
	require.Nil(t, results)
	require.Len(t, second, 3)
	require.Equal(t, fmt.Sprintf("%d-%s", 5000+rolesPerListPage, testRealCustomerID), second[0].GetId().GetResource())
}

// A role deleted between List calls shifts the roles after it. The last role returned is gone,
// so its successor must still be listed.
func TestRoleAssignmentList_LastReturnedRoleDeletedMidSync_SkipsNoRole(t *testing.T) {
	api := newFakeDirectoryAPI()
	var roles []*admin.Role
	var assignments []*admin.RoleAssignment
	for i := 0; i < rolesPerListPage+3; i++ {
		id := int64(5000 + i)
		roles = append(roles, &admin.Role{RoleId: id, RoleName: fmt.Sprintf("Role %d", i)})
		assignments = append(assignments, scopedAssignment(int64(60000+i), id, testUserID, "user", ""))
	}
	api.rolePages = [][]*admin.Role{roles}
	api.roles = newFakeRoleAssignmentAPI(assignments...)
	o := newTestRoleAssignmentBuilder(t, api)

	first, results, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, first, rolesPerListPage)

	// Delete the last role returned, and one before it.
	api.mu.Lock()
	var kept []*admin.Role
	for _, r := range roles {
		if r.RoleId != 5000+rolesPerListPage-1 && r.RoleId != 5003 {
			kept = append(kept, r)
		}
	}
	api.rolePages = [][]*admin.Role{kept}
	api.mu.Unlock()

	second, results, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore(), PageToken: pagination.Token{Token: results.NextPageToken}})
	require.NoError(t, err)
	require.Nil(t, results)
	var ids []string
	for _, r := range second {
		ids = append(ids, r.GetId().GetResource())
	}
	require.Equal(t, []string{
		fmt.Sprintf("%d-%s", 5000+rolesPerListPage, testRealCustomerID),
		fmt.Sprintf("%d-%s", 5000+rolesPerListPage+1, testRealCustomerID),
		fmt.Sprintf("%d-%s", 5000+rolesPerListPage+2, testRealCustomerID),
	}, ids)
}

func TestRoleAssignmentList_CustomerLookupError_IsReturned(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.usersStatus = http.StatusInternalServerError
	o := newTestRoleAssignmentBuilder(t, api)
	_, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.Error(t, err)
}

func TestRoleAssignmentGrants_ReturnsAssignmentsAtTheBindingScopeOnly(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, "222", "user", testOrgUnitA),
		scopedAssignment(13, scopableRoleID, "grp1", "group", testOrgUnitA),
		scopedAssignment(14, scopableRoleID, testUserID, "user", testOrgUnitB),
		scopedAssignment(15, customerOnlyRoleID, "333", "user", ""),
	)
	o := newTestRoleAssignmentBuilder(t, api)
	ss := newFakeSessionStore()
	attrs := rs.SyncOpAttrs{Session: ss}

	grants, _, err := o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testOrgUnitA), attrs)
	require.NoError(t, err)
	require.Len(t, grants, 2)
	byID := map[string]*v2.Grant{}
	for _, g := range grants {
		byID[g.GetId()] = g
	}
	requireResourceID(t, &v2.ResourceId{ResourceType: "user", Resource: "222"}, byID["12"].GetPrincipal().GetId())
	group := byID["13"]
	requireResourceID(t, &v2.ResourceId{ResourceType: "group", Resource: "grp1"}, group.GetPrincipal().GetId())
	expandable := &v2.GrantExpandable{}
	groupAnnos := annotations.Annotations(group.GetAnnotations())
	found, err := groupAnnos.Pick(expandable)
	require.NoError(t, err)
	require.True(t, found, "a group's assignment must expand to its members")
	require.Equal(t, []string{"group:grp1:member"}, expandable.GetEntitlementIds())

	grants, _, err = o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testRealCustomerID), attrs)
	require.NoError(t, err)
	require.Len(t, grants, 1)
	require.Equal(t, "11", grants[0].GetId())

	require.Equal(t, 1, len(api.roles.listQueries), "the role's bindings must share one listing through the session cache")

	grants, _, err = o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1002-"+testRealCustomerID), attrs)
	require.NoError(t, err)
	require.Len(t, grants, 1)
	require.Equal(t, 2, len(api.roles.listQueries))
}

// failingSessionStore fails every read and write.
type failingSessionStore struct{ *fakeSessionStore }

func (failingSessionStore) Get(context.Context, string, ...sessions.SessionStoreOption) ([]byte, bool, error) {
	return nil, false, errors.New("session store unavailable")
}

func (failingSessionStore) SetMany(context.Context, map[string][]byte, ...sessions.SessionStoreOption) error {
	return errors.New("session store unavailable")
}

// A failing session store is an error, not a reason to list the role once per binding.
func TestRoleAssignment_FailingSessionStore_IsAnError(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newTestRoleAssignmentBuilder(t, api)
	attrs := rs.SyncOpAttrs{Session: failingSessionStore{newFakeSessionStore()}}

	_, _, err := o.List(context.Background(), nil, attrs)
	require.ErrorContains(t, err, "failed to cache role assignments")

	_, _, err = o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testRealCustomerID), attrs)
	require.ErrorContains(t, err, "failed to read cached role assignments")
}

// A missing cache entry, as in a targeted sync, lists the role's assignments.
func TestRoleAssignmentGrants_CacheMiss_ListsTheRole(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newTestRoleAssignmentBuilder(t, api)

	grants, _, err := o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testRealCustomerID), rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, grants, 1)
	require.Equal(t, 1, len(api.roles.listQueries))
}

// A condition is per assignment, so it goes on the grant's metadata.
func TestRoleAssignmentGrants_ConditionIsGrantMetadata(t *testing.T) {
	const condition = "resource.type == 'cloudidentity.googleapis.com/Group'"
	conditional := scopedAssignment(11, scopableRoleID, testUserID, "user", "")
	conditional.Condition = condition
	api := newFakeDirectoryAPI(conditional, scopedAssignment(12, scopableRoleID, "user2", "user", ""))
	o := newTestRoleAssignmentBuilder(t, api)
	attrs := rs.SyncOpAttrs{Session: newFakeSessionStore()}

	res, _, err := o.List(context.Background(), nil, attrs)
	require.NoError(t, err)
	require.Len(t, res, 1)
	grants, _, err := o.Grants(context.Background(), res[0], attrs)
	require.NoError(t, err)
	require.Len(t, grants, 2)
	for _, g := range grants {
		meta := &v2.GrantMetadata{}
		annos := annotations.Annotations(g.GetAnnotations())
		found, err := annos.Pick(meta)
		require.NoError(t, err)
		if g.GetId() == "11" {
			require.True(t, found)
			require.Equal(t, map[string]any{"condition": condition}, meta.GetMetadata().AsMap())
		} else {
			require.False(t, found, "an unconditional assignment has no metadata")
		}
	}
}

// As in the Azure connector, a user holding the role at the scope through a conditional
// assignment already holds it.
func TestRoleAssignmentGrant_ConditionalAssignmentExists_ReturnsAlreadyExists(t *testing.T) {
	a := scopedAssignment(11, scopableRoleID, testUserID, "user", "")
	a.Condition = "resource.type == 'cloudidentity.googleapis.com/Group'"
	api := newFakeDirectoryAPI(a)
	o := newTestRoleAssignmentBuilder(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testRealCustomerID))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Len(t, grants, 1)
	require.Equal(t, "11", grants[0].GetId())
}

func TestRoleAssignmentGrants_ListError_IsReturned(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.roles.listStatus = http.StatusNotFound
	o := newTestRoleAssignmentBuilder(t, api)
	_, _, err := o.Grants(context.Background(), roleAssignmentResourceForTest(t, "1001-"+testRealCustomerID), rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.Error(t, err, "an empty result would read as every assignment of the role being removed")
}

func TestRoleAssignmentGrant_OrgUnitScope_CreatesOrgUnitAssignment(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newTestRoleAssignmentBuilder(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testOrgUnitA))
	require.NoError(t, err)
	require.Empty(t, annos)
	require.Len(t, grants, 1)
	created := api.roles.assignments[api.roles.nextID]
	require.Equal(t, strconv.FormatInt(api.roles.nextID, 10), grants[0].GetId())
	require.Equal(t, "ORG_UNIT", created.ScopeType)
	require.Equal(t, testOrgUnitA, created.OrgUnitId, "Google rejects the id:-prefixed form")
	require.Equal(t, scopableRoleID, created.RoleId)
	require.Equal(t, testUserID, created.AssignedTo)
}

func TestRoleAssignmentGrant_ReadsRoleAndScopeFromTrait(t *testing.T) {
	api := newFakeDirectoryAPI()
	o := newTestRoleAssignmentBuilder(t, api)
	// A binding C1 builds for a role and scope that was never synced: only the trait says
	// what it is.
	r, err := rs.NewScopeBindingResource("unsynced", resourceTypeRoleAssignment, "opaque-id",
		[]rs.ScopeBindingTraitOption{
			rs.WithRoleScopeRoleId(&v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: "1001"}),
			rs.WithRoleScopeResourceId(&v2.ResourceId{ResourceType: resourceTypeOrgUnit.Id, Resource: "id:" + testOrgUnitA}),
		})
	require.NoError(t, err)

	grants, _, err := o.Grant(context.Background(), testUserPrincipal(), &v2.Entitlement{Id: "role_assignment:opaque-id:assigned", Resource: r})
	require.NoError(t, err)
	require.Len(t, grants, 1)
	created := api.roles.assignments[api.roles.nextID]
	require.Equal(t, "ORG_UNIT", created.ScopeType)
	require.Equal(t, testOrgUnitA, created.OrgUnitId)
	require.Equal(t, scopableRoleID, created.RoleId)
}

func TestBindingScope_UnsupportedTraitScope_IsInvalidArgument(t *testing.T) {
	r, err := rs.NewScopeBindingResource("x", resourceTypeRoleAssignment, "1001-"+testRealCustomerID,
		[]rs.ScopeBindingTraitOption{
			rs.WithRoleScopeRoleId(&v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: "1001"}),
			rs.WithRoleScopeResourceId(&v2.ResourceId{ResourceType: resourceTypeGroup.Id, Resource: "grp1"}),
		})
	require.NoError(t, err)
	_, err = newTestRoleAssignmentBuilder(t, newFakeDirectoryAPI()).bindingScope(context.Background(), r)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "the trait wins over the ID, so a bad trait is not papered over")
}

func TestRoleAssignmentGrant_OrganizationScope_CreatesCustomerAssignment(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", testOrgUnitA))
	o := newTestRoleAssignmentBuilder(t, api)

	grants, _, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testRealCustomerID))
	require.NoError(t, err)
	require.Len(t, grants, 1)
	created := api.roles.assignments[api.roles.nextID]
	require.Equal(t, "CUSTOMER", created.ScopeType)
	require.Empty(t, created.OrgUnitId)
}

func TestRoleAssignmentGrant_AlreadyAssignedAtScope_ReturnsExistingAssignment(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, testUserID, "user", testOrgUnitA),
	)
	api.roles.assignments[12].ExpirationDetails = &admin.ExpirationDetails{ExpireTime: "2030-01-01T00:00:00Z"}
	o := newTestRoleAssignmentBuilder(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testOrgUnitA))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Len(t, grants, 1)
	require.Equal(t, "12", grants[0].GetId(), "the assignment at the binding's scope, not the CUSTOMER one")
	require.Len(t, api.roles.assignments, 2)
}

func TestRoleAssignmentGrant_CustomerOnlyRoleAtOrgUnit_IsFailedPrecondition(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.roles.customerOnlyRoles = map[int64]bool{customerOnlyRoleID: true}
	o := newTestRoleAssignmentBuilder(t, api)

	_, _, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1002-"+testOrgUnitA))
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "whole organization")
}

func TestRoleAssignmentGrant_GroupPrincipal_IsInvalidArgument(t *testing.T) {
	o := newTestRoleAssignmentBuilder(t, newFakeDirectoryAPI())
	group := &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeGroup.Id, Resource: "grp1"}}
	_, _, err := o.Grant(context.Background(), group, scopedEntitlement(t, "1001-"+testRealCustomerID))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestRoleAssignmentRevoke_IgnoresGrantID_DeletesTheAssignmentAtTheScope(t *testing.T) {
	// The grant ID names the user's CUSTOMER assignment, but the binding is the org unit.
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, testUserID, "user", testOrgUnitA),
	)
	o := newTestRoleAssignmentBuilder(t, api)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testOrgUnitA, "11"))
	require.NoError(t, err)
	require.Empty(t, annos)
	require.Equal(t, []string{"12"}, api.roles.deleted)
}

// As in the Azure connector, a conditional assignment is the user's assignment at the scope.
func TestRoleAssignmentRevoke_ConditionalAssignment_IsDeleted(t *testing.T) {
	a := scopedAssignment(11, scopableRoleID, testUserID, "user", "")
	a.Condition = "resource.type == 'cloudidentity.googleapis.com/Group'"
	api := newFakeDirectoryAPI(a)
	o := newTestRoleAssignmentBuilder(t, api)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testRealCustomerID, sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.Empty(t, annos)
	require.Equal(t, []string{"11"}, api.roles.deleted)
}

func TestRoleAssignmentRevoke_NoAssignment_ReportsAlreadyRevoked(t *testing.T) {
	api := newFakeDirectoryAPI()
	o := newTestRoleAssignmentBuilder(t, api)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testRealCustomerID, "12"))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
}

func TestRoleAssignmentRevoke_PlaceholderGrantID_DeletesOnlyTheAssignmentAtTheScope(t *testing.T) {
	// C1 has no grant ID on file: empty, the SDK sentinel, or the KSUID the direct
	// connector-action path mints.
	placeholders := map[string]string{"empty": "", "sentinel": sdkGrant.UnknownGrantId, "ksuid": "3GVXXpn3Vgo9sCNkpYh8Xoot8hI"}
	for name, grantID := range placeholders {
		t.Run(name, func(t *testing.T) {
			api := newFakeDirectoryAPI(
				scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
				scopedAssignment(12, scopableRoleID, testUserID, "user", testOrgUnitA),
				scopedAssignment(13, scopableRoleID, testUserID, "user", testOrgUnitB),
				scopedAssignment(14, scopableRoleID, "grp1", "group", testOrgUnitA),
			)
			o := newTestRoleAssignmentBuilder(t, api)

			annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testOrgUnitA, grantID))
			require.NoError(t, err)
			require.Empty(t, annos)
			require.Equal(t, []string{"12"}, api.roles.deleted)
		})
	}
}

func TestRoleAssignmentRevoke_PlaceholderGrantID_NoAssignmentAtScope_ReportsAlreadyRevoked(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newTestRoleAssignmentBuilder(t, api)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testOrgUnitA, sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.roles.deleted, "the CUSTOMER assignment is a different binding")
}

func TestOrgUnitList_StripsIDPrefixAndParentsTopLevelUnitsToOrganization(t *testing.T) {
	o := newTestOrgUnitBuilder(t, newFakeDirectoryAPI())
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, res, 2)
	require.Equal(t, testOrgUnitA, res[0].GetId().GetResource())
	requireResourceID(t, &v2.ResourceId{ResourceType: "organization", Resource: testRealCustomerID}, res[0].GetParentResourceId())
	require.Equal(t, testOrgUnitB, res[1].GetId().GetResource())
	requireResourceID(t, &v2.ResourceId{ResourceType: "org_unit", Resource: testOrgUnitA}, res[1].GetParentResourceId())
}

func TestRoleBuilder_ScopedRoles_HasNoMemberEntitlementOrGrants(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := roleBuilder(newTestScopedClient(t, api), testCustomerID, true)
	role := &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: "1001"}}

	ents, _, err := o.Entitlements(context.Background(), role, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Empty(t, ents)
	grants, _, err := o.Grants(context.Background(), role, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Empty(t, grants)
	require.Zero(t, len(api.roles.listQueries))

	// The SDK skips both calls; the flat model's shared role type stays unannotated.
	skip := &v2.SkipEntitlementsAndGrants{}
	scopedAnnos := annotations.Annotations(o.ResourceType(context.Background()).GetAnnotations())
	require.True(t, scopedAnnos.Contains(skip))
	flatAnnos := annotations.Annotations(roleBuilder(newTestScopedClient(t, api), testCustomerID, false).ResourceType(context.Background()).GetAnnotations())
	require.False(t, flatAnnos.Contains(skip))
	sharedAnnos := annotations.Annotations(resourceTypeRole.GetAnnotations())
	require.False(t, sharedAnnos.Contains(skip))
}

func TestResourceSyncers_ScopedRolesSettingAddsTheScopedTypes(t *testing.T) {
	registered := func(useScopedRoles bool) []string {
		c := &GoogleWorkspace{
			customerID:     testCustomerID,
			client:         newTestScopedClient(t, newFakeDirectoryAPI()),
			useScopedRoles: useScopedRoles,
		}
		var ids []string
		for _, s := range c.ResourceSyncers(context.Background()) {
			ids = append(ids, s.ResourceType(context.Background()).GetId())
		}
		return ids
	}

	flat := []string{resourceTypeRole.Id, resourceTypeUser.Id}
	require.ElementsMatch(t, flat, registered(false))
	require.ElementsMatch(t, append(flat, resourceTypeOrganization.Id, resourceTypeOrgUnit.Id, resourceTypeRoleAssignment.Id), registered(true))
}

func TestRoleAssignmentEntitlements_GrantableOnlyToUsers(t *testing.T) {
	o := newTestRoleAssignmentBuilder(t, newFakeDirectoryAPI())
	r := &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeRoleAssignment.Id, Resource: "1001-" + testOrgUnitA}}

	ents, _, err := o.Entitlements(context.Background(), r, rs.SyncOpAttrs{})
	require.NoError(t, err)
	require.Len(t, ents, 1)
	require.Len(t, ents[0].GetGrantableTo(), 1)
	require.Equal(t, resourceTypeUser.Id, ents[0].GetGrantableTo()[0].GetId())
}

func TestRoleAssignmentSyncers_MissingOrgUnitScope_FailInsteadOfDisappearing(t *testing.T) {
	c := &GoogleWorkspace{customerID: testCustomerID, administratorEmail: "admin@example.com", useScopedRoles: true}
	client := newTestScopedClient(t, newFakeDirectoryAPI())
	client.OrgUnitService = nil

	syncers := c.roleAssignmentSyncers(client)
	require.Len(t, syncers, 3)
	for _, s := range syncers {
		_, _, err := s.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
		require.Error(t, err)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		require.Contains(t, err.Error(), admin.AdminDirectoryOrgunitReadonlyScope)
	}
}

func requireResourceID(t *testing.T, want, got *v2.ResourceId) {
	t.Helper()
	require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

func TestRoleAssignmentRevoke_RealGrantIDNotFound_ReassignedAtScope_DeletesCurrentAssignment(t *testing.T) {
	// The role was removed and assigned again at the same scope since the last sync: the grant
	// ID on file (12) is gone, and the user holds the role as 13.
	api := newFakeDirectoryAPI(scopedAssignment(13, scopableRoleID, testUserID, "user", testOrgUnitA))
	o := newTestRoleAssignmentBuilder(t, api)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testOrgUnitA, "12"))
	require.NoError(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyRevoked{}), "the user still held the role")
	require.Equal(t, []string{"13"}, api.roles.deleted)
}

func TestRoleAssignmentRevoke_UnknownUserID_ReportsAlreadyRevoked(t *testing.T) {
	// Google answers a lookup for a user ID it doesn't recognize with 400 "Invalid User Id".
	api := newFakeDirectoryAPI()
	api.roles.listStatus = http.StatusBadRequest
	api.roles.listMessage = "Invalid User Id"
	o := newTestRoleAssignmentBuilder(t, api)

	for _, grantID := range []string{sdkGrant.UnknownGrantId, "12"} {
		annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001-"+testRealCustomerID, grantID))
		require.NoError(t, err, grantID)
		require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}), grantID)
	}
	require.Empty(t, api.roles.deleted)
}

func TestRoleAssignmentRevoke_GroupPrincipal_IsInvalidArgument(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(14, scopableRoleID, "grp1", "group", ""))
	o := newTestRoleAssignmentBuilder(t, api)
	grant := scopedGrant(t, "1001-"+testRealCustomerID, "14")
	grant.Principal = &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeGroup.Id, Resource: "grp1"}}

	_, err := o.Revoke(context.Background(), grant)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Empty(t, api.roles.deleted)
}

func TestRoleAssignmentGrant_ConflictWithoutDirectAssignment_IsFailedPrecondition(t *testing.T) {
	// The insert conflicts, but the user holds no direct assignment at the scope (here, one
	// the fake files under the same ID as a group's): not proof that the grant exists.
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "group", ""))
	o := newTestRoleAssignmentBuilder(t, api)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testRealCustomerID))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "retry the request")
	require.Empty(t, grants)
	require.False(t, annos.Contains(&v2.GrantAlreadyExists{}))
}

// Google answers a super admin role at an org unit with 503 every time.
func TestRoleAssignmentGrant_SuperAdminAtOrgUnit_IsFailedPrecondition(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.roles.insertStatus = http.StatusServiceUnavailable
	o := newTestRoleAssignmentBuilder(t, api)

	_, _, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, fmt.Sprintf("%d-%s", superAdminRoleID, testOrgUnitA)))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "super admin")

	// Any other role keeps the 503.
	_, _, err = o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, fmt.Sprintf("%d-%s", scopableRoleID, testOrgUnitA)))
	require.Error(t, err)
	require.NotEqual(t, codes.FailedPrecondition, status.Code(err))
	require.NotContains(t, err.Error(), "super admin")
}

func TestRoleAssignmentGrant_ConflictLookupFails_ReturnsError(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	api.roles.listStatus = http.StatusServiceUnavailable
	o := newTestRoleAssignmentBuilder(t, api)

	_, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testRealCustomerID))
	require.Error(t, err)
	require.False(t, annos.Contains(&v2.GrantAlreadyExists{}))
}

func TestRoleAssignmentGrant_PreconditionFailedAtOrganization_IsNotRelabelled(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.roles.insertStatus = http.StatusPreconditionFailed
	o := newTestRoleAssignmentBuilder(t, api)

	_, _, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001-"+testRealCustomerID))
	require.Error(t, err)
	require.NotContains(t, err.Error(), "at org unit", "the org-unit explanation only fits an org-unit insert")
}

func TestRoleAssignmentEntitlements_SystemRole_CarriesRoleDuties(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", testOrgUnitA),
		scopedAssignment(12, customerOnlyRoleID, testUserID, "user", ""),
	)
	api.rolePages[0][0].RoleName = roleNameHelpDeskAdmin
	api.rolePages[0][0].IsSystemRole = true
	api.rolePages[0][1].RoleName = roleNameHelpDeskAdmin // not a system role: no duties
	o := newTestRoleAssignmentBuilder(t, api)
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.NoError(t, err)
	require.Len(t, res, 2)

	for _, r := range res {
		ents, _, err := o.Entitlements(context.Background(), r, rs.SyncOpAttrs{Session: newFakeSessionStore()})
		require.NoError(t, err)
		require.Len(t, ents, 1)
		got := dutiesOf(t, ents[0])
		if strings.HasPrefix(r.GetId().GetResource(), "1001-") {
			require.Equal(t, len(roleDutyMappingsFor(roleNameHelpDeskAdmin)), len(got))
			require.NotEmpty(t, got)
		} else {
			require.Empty(t, got)
		}
	}
}

func TestBindingScope_TraitRoleIsNotARole_IsInvalidArgument(t *testing.T) {
	r, err := rs.NewScopeBindingResource("x", resourceTypeRoleAssignment, "1001-"+testRealCustomerID,
		[]rs.ScopeBindingTraitOption{
			rs.WithRoleScopeRoleId(&v2.ResourceId{ResourceType: resourceTypeUser.Id, Resource: "1001"}),
			rs.WithRoleScopeResourceId(&v2.ResourceId{ResourceType: resourceTypeOrganization.Id, Resource: testRealCustomerID}),
		})
	require.NoError(t, err)
	_, err = newTestRoleAssignmentBuilder(t, newFakeDirectoryAPI()).bindingScope(context.Background(), r)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

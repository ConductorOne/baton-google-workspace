package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	sdkGrant "github.com/conductorone/baton-sdk/pkg/types/grant"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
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

// fakeDirectoryAPI serves the directory endpoints scoped roles read, and hands role
// assignments to fakeRoleAssignmentAPI.
type fakeDirectoryAPI struct {
	roles       *fakeRoleAssignmentAPI
	rolePages   [][]*admin.Role
	privileges  []*admin.Privilege
	orgUnits    []*admin.OrgUnit
	usersStatus int
}

func (f *fakeDirectoryAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const customerPrefix = "/admin/directory/v1/customer/" + testCustomerID
	path := r.URL.Path
	switch {
	case strings.HasPrefix(path, customerPrefix+"/roleassignments"):
		f.roles.ServeHTTP(w, r)
	case path == customerPrefix+"/roles":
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
	case path == customerPrefix+"/roles/ALL/privileges":
		_ = json.NewEncoder(w).Encode(&admin.Privileges{Items: f.privileges})
	case path == customerPrefix+"/orgunits":
		if r.URL.Query().Get("type") != "ALL" {
			writeGoogleError(w, http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(&admin.OrgUnits{OrganizationUnits: f.orgUnits})
	case path == "/admin/directory/v1/users":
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
		privileges: []*admin.Privilege{
			{ServiceId: "svc", PrivilegeName: "PARENT", IsOuScopable: true, ChildPrivileges: []*admin.Privilege{
				{ServiceId: "svc", PrivilegeName: "USERS_RETRIEVE", IsOuScopable: true},
			}},
			{ServiceId: "svc", PrivilegeName: "GROUPS_RETRIEVE", IsOuScopable: false},
		},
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

func scopedAssignment(id, roleID int64, assignee, assigneeType, orgUnitID string) *admin.RoleAssignment {
	a := &admin.RoleAssignment{RoleAssignmentId: id, RoleId: roleID, AssignedTo: assignee, AssigneeType: assigneeType, ScopeType: "CUSTOMER"}
	if orgUnitID != "" {
		a.ScopeType = "ORG_UNIT"
		a.OrgUnitId = orgUnitID
	}
	return a
}

func scopedRoleResourceForTest(t *testing.T, id string) *v2.Resource {
	t.Helper()
	r, err := rs.NewResource(id, resourceTypeScopedRole, id)
	require.NoError(t, err)
	return r
}

func scopedEntitlement(t *testing.T, id string) *v2.Entitlement {
	t.Helper()
	return &v2.Entitlement{Id: "scoped_role:" + id + ":assigned", Resource: scopedRoleResourceForTest(t, id)}
}

func scopedGrant(t *testing.T, id, grantID string) *v2.Grant {
	t.Helper()
	return &v2.Grant{Id: grantID, Entitlement: scopedEntitlement(t, id), Principal: testUserPrincipal()}
}

func listAll(t *testing.T, o *scopedRoleResourceType) [][]*v2.Resource {
	t.Helper()
	var pages [][]*v2.Resource
	token := ""
	for i := 0; i < 100; i++ {
		res, results, err := o.List(context.Background(), nil, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token}})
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

func TestScopedRoleID_RoundTrip(t *testing.T) {
	for _, s := range []roleScope{{roleID: "1001"}, {roleID: "1001", orgUnitID: testOrgUnitA}} {
		got, err := parseScopedRoleID(s.resourceID())
		require.NoError(t, err)
		require.Equal(t, s, got)
	}
	require.Equal(t, "1001:organization", roleScope{roleID: "1001"}.resourceID())
	require.Equal(t, "1001:org_unit:"+testOrgUnitA, roleScope{roleID: "1001", orgUnitID: testOrgUnitA}.resourceID())

	for _, bad := range []string{"", "1001", "1001:customer", "1001:org_unit", "1001:org_unit:", ":organization", "1001:organization:x"} {
		_, err := parseScopedRoleID(bad)
		require.Error(t, err, bad)
		require.Equal(t, codes.InvalidArgument, status.Code(err), bad)
	}
}

func TestScopedRoleList_BindsEveryRoleToOrganizationAndScopableRolesToOrgUnits(t *testing.T) {
	o := newScopedRoleBuilder(newTestScopedClient(t, newFakeDirectoryAPI()), testCustomerID)
	pages := listAll(t, o)
	require.Len(t, pages, 1)

	byID := map[string]*v2.Resource{}
	for _, r := range pages[0] {
		byID[r.GetId().GetResource()] = r
	}
	require.ElementsMatch(t, []string{
		"1001:organization", "1001:org_unit:" + testOrgUnitA, "1001:org_unit:" + testOrgUnitB,
		"1002:organization",
		"1003:organization",
	}, keys(byID))

	org := byID["1001:organization"]
	trait, err := rs.GetScopeBindingTrait(org)
	require.NoError(t, err)
	requireResourceID(t, &v2.ResourceId{ResourceType: "role", Resource: "1001"}, trait.GetRoleId())
	requireResourceID(t, &v2.ResourceId{ResourceType: "organization", Resource: testRealCustomerID}, trait.GetScopeResourceId())
	requireResourceID(t, trait.GetScopeResourceId(), org.GetParentResourceId())
	require.Equal(t, "Help Desk (whole organization)", org.GetDisplayName())

	ou := byID["1001:org_unit:"+testOrgUnitB]
	trait, err = rs.GetScopeBindingTrait(ou)
	require.NoError(t, err)
	requireResourceID(t, &v2.ResourceId{ResourceType: "org_unit", Resource: testOrgUnitB}, trait.GetScopeResourceId())
	require.Equal(t, "Help Desk (/Sales/EMEA)", ou.GetDisplayName())
}

func TestScopedRoleList_PagesAcrossRolePagesAndSplitsLargePagesBetweenRoles(t *testing.T) {
	api := newFakeDirectoryAPI()
	scopable := api.rolePages[0][0]
	second := &admin.Role{RoleId: 1004, RoleName: "User Admin", RolePrivileges: scopable.RolePrivileges}
	api.rolePages = [][]*admin.Role{{scopable, second}, {api.rolePages[0][1]}}
	api.orgUnits = nil
	for i := 0; i < scopedRolesPerPage; i++ {
		api.orgUnits = append(api.orgUnits, &admin.OrgUnit{OrgUnitId: fmt.Sprintf("id:ou%d", i), OrgUnitPath: fmt.Sprintf("/ou%d", i), ParentOrgUnitPath: "/"})
	}
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	pages := listAll(t, o)
	require.Len(t, pages, 3, "each scopable role fills a page; the second roles page is its own page")
	require.Len(t, pages[0], scopedRolesPerPage+1)
	require.Len(t, pages[1], scopedRolesPerPage+1)
	require.Len(t, pages[2], 1)
	require.Equal(t, "1001:organization", pages[0][0].GetId().GetResource())
	require.Equal(t, "1004:organization", pages[1][0].GetId().GetResource())
	require.Equal(t, "1002:organization", pages[2][0].GetId().GetResource())
}

func TestScopedRoleList_CustomerLookupError_IsReturned(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.usersStatus = http.StatusInternalServerError
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)
	_, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{})
	require.Error(t, err)
}

func TestScopedRoleGrants_ReturnsAssignmentsAtTheBindingScopeOnly(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, "222", "user", testOrgUnitA),
		scopedAssignment(13, scopableRoleID, "grp1", "group", testOrgUnitA),
		scopedAssignment(14, scopableRoleID, testUserID, "user", testOrgUnitB),
		scopedAssignment(15, customerOnlyRoleID, "333", "user", ""),
	)
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)
	ss := newFakeSessionStore()
	attrs := rs.SyncOpAttrs{Session: ss}

	grants, _, err := o.Grants(context.Background(), scopedRoleResourceForTest(t, "1001:org_unit:"+testOrgUnitA), attrs)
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

	grants, _, err = o.Grants(context.Background(), scopedRoleResourceForTest(t, "1001:organization"), attrs)
	require.NoError(t, err)
	require.Len(t, grants, 1)
	require.Equal(t, "11", grants[0].GetId())

	grants, _, err = o.Grants(context.Background(), scopedRoleResourceForTest(t, "1001:org_unit:03phnone"), attrs)
	require.NoError(t, err)
	require.Empty(t, grants)

	require.Equal(t, 1, len(api.roles.listQueries), "the role's bindings must share one listing through the session cache")

	grants, _, err = o.Grants(context.Background(), scopedRoleResourceForTest(t, "1002:organization"), attrs)
	require.NoError(t, err)
	require.Len(t, grants, 1)
	require.Equal(t, 2, len(api.roles.listQueries))
}

func TestScopedRoleGrants_WithoutSession_ListsEachTime(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)
	for i := 0; i < 2; i++ {
		grants, _, err := o.Grants(context.Background(), scopedRoleResourceForTest(t, "1001:organization"), rs.SyncOpAttrs{})
		require.NoError(t, err)
		require.Len(t, grants, 1)
	}
	require.Equal(t, 2, len(api.roles.listQueries))
}

func TestScopedRoleGrants_ListError_IsReturned(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.roles.listStatus = http.StatusNotFound
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)
	_, _, err := o.Grants(context.Background(), scopedRoleResourceForTest(t, "1001:organization"), rs.SyncOpAttrs{Session: newFakeSessionStore()})
	require.Error(t, err, "an empty result would read as every assignment of the role being removed")
}

func TestScopedRoleGrant_OrgUnitScope_CreatesOrgUnitAssignment(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001:org_unit:"+testOrgUnitA))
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

func TestScopedRoleGrant_OrganizationScope_CreatesCustomerAssignment(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", testOrgUnitA))
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	grants, _, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001:organization"))
	require.NoError(t, err)
	require.Len(t, grants, 1)
	created := api.roles.assignments[api.roles.nextID]
	require.Equal(t, "CUSTOMER", created.ScopeType)
	require.Empty(t, created.OrgUnitId)
}

func TestScopedRoleGrant_AlreadyAssignedAtScope_ReturnsExistingAssignment(t *testing.T) {
	api := newFakeDirectoryAPI(
		scopedAssignment(11, scopableRoleID, testUserID, "user", ""),
		scopedAssignment(12, scopableRoleID, testUserID, "user", testOrgUnitA),
	)
	api.roles.assignments[12].ExpirationDetails = &admin.ExpirationDetails{ExpireTime: "2030-01-01T00:00:00Z"}
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	grants, annos, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1001:org_unit:"+testOrgUnitA))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyExists{}))
	require.Len(t, grants, 1)
	require.Equal(t, "12", grants[0].GetId(), "the assignment at the binding's scope, not the CUSTOMER one")
	require.Len(t, api.roles.assignments, 2)
}

func TestScopedRoleGrant_CustomerOnlyRoleAtOrgUnit_IsFailedPrecondition(t *testing.T) {
	api := newFakeDirectoryAPI()
	api.roles.customerOnlyRoles = map[int64]bool{customerOnlyRoleID: true}
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	_, _, err := o.Grant(context.Background(), testUserPrincipal(), scopedEntitlement(t, "1002:org_unit:"+testOrgUnitA))
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "whole organization")
}

func TestScopedRoleGrant_GroupPrincipal_IsInvalidArgument(t *testing.T) {
	o := newScopedRoleBuilder(newTestScopedClient(t, newFakeDirectoryAPI()), testCustomerID)
	group := &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeGroup.Id, Resource: "grp1"}}
	_, _, err := o.Grant(context.Background(), group, scopedEntitlement(t, "1001:organization"))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestScopedRoleRevoke_RealGrantID_DeletesByID(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(12, scopableRoleID, testUserID, "user", testOrgUnitA))
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001:org_unit:"+testOrgUnitA, "12"))
	require.NoError(t, err)
	require.Empty(t, annos)
	require.Equal(t, []string{"12"}, api.roles.deleted)
	require.Zero(t, len(api.roles.listQueries))
}

func TestScopedRoleRevoke_RealGrantIDNotFound_ReportsAlreadyRevoked(t *testing.T) {
	api := newFakeDirectoryAPI()
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001:organization", "12"))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
}

func TestScopedRoleRevoke_PlaceholderGrantID_DeletesOnlyTheAssignmentAtTheScope(t *testing.T) {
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
			o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

			annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001:org_unit:"+testOrgUnitA, grantID))
			require.NoError(t, err)
			require.Empty(t, annos)
			require.Equal(t, []string{"12"}, api.roles.deleted)
		})
	}
}

func TestScopedRoleRevoke_PlaceholderGrantID_NoAssignmentAtScope_ReportsAlreadyRevoked(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := newScopedRoleBuilder(newTestScopedClient(t, api), testCustomerID)

	annos, err := o.Revoke(context.Background(), scopedGrant(t, "1001:org_unit:"+testOrgUnitA, sdkGrant.UnknownGrantId))
	require.NoError(t, err)
	require.True(t, annos.Contains(&v2.GrantAlreadyRevoked{}))
	require.Empty(t, api.roles.deleted, "the CUSTOMER assignment is a different binding")
}

func TestOrgUnitList_StripsIDPrefixAndParentsTopLevelUnitsToOrganization(t *testing.T) {
	o := newOrgUnitBuilder(newTestScopedClient(t, newFakeDirectoryAPI()), testCustomerID)
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{})
	require.NoError(t, err)
	require.Len(t, res, 2)
	require.Equal(t, testOrgUnitA, res[0].GetId().GetResource())
	requireResourceID(t, &v2.ResourceId{ResourceType: "organization", Resource: testRealCustomerID}, res[0].GetParentResourceId())
	require.Equal(t, testOrgUnitB, res[1].GetId().GetResource())
	requireResourceID(t, &v2.ResourceId{ResourceType: "org_unit", Resource: testOrgUnitA}, res[1].GetParentResourceId())
}

func TestOrganizationList_UsesImmutableCustomerID(t *testing.T) {
	o := newOrganizationBuilder(newTestScopedClient(t, newFakeDirectoryAPI()), testCustomerID)
	res, _, err := o.List(context.Background(), nil, rs.SyncOpAttrs{})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Equal(t, testRealCustomerID, res[0].GetId().GetResource(), "not the configured alias %s", testCustomerID)
}

func TestRoleBuilder_ScopedRoles_HasNoMemberEntitlementOrGrants(t *testing.T) {
	api := newFakeDirectoryAPI(scopedAssignment(11, scopableRoleID, testUserID, "user", ""))
	o := roleBuilder(newTestScopedClient(t, api), testCustomerID, true)
	role := &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: "1001"}}

	ents, _, err := o.Entitlements(context.Background(), role, rs.SyncOpAttrs{})
	require.NoError(t, err)
	require.Empty(t, ents)
	grants, _, err := o.Grants(context.Background(), role, rs.SyncOpAttrs{})
	require.NoError(t, err)
	require.Empty(t, grants)
	require.Zero(t, len(api.roles.listQueries))
}

func TestScopedRoleSyncers_MissingOrgUnitScope_FailInsteadOfDisappearing(t *testing.T) {
	c := &GoogleWorkspace{customerID: testCustomerID, administratorEmail: "admin@example.com", useScopedRoles: true}
	client := newTestScopedClient(t, newFakeDirectoryAPI())
	client.OrgUnitService = nil

	syncers := c.scopedRoleSyncers(client)
	require.Len(t, syncers, 3)
	for _, s := range syncers {
		_, _, err := s.List(context.Background(), nil, rs.SyncOpAttrs{})
		require.Error(t, err)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		require.Contains(t, err.Error(), admin.AdminDirectoryOrgunitReadonlyScope)
	}
}

func requireResourceID(t *testing.T, want, got *v2.ResourceId) {
	t.Helper()
	require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

func keys[V any](m map[string]V) []string {
	rv := make([]string, 0, len(m))
	for k := range m {
		rv = append(rv, k)
	}
	return rv
}

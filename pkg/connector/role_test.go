package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	directoryAdmin "google.golang.org/api/admin/directory/v1"
	"google.golang.org/api/option"

	gwclient "github.com/conductorone/baton-google-workspace/pkg/client"
)

const (
	testRoleID     = "8109553237360641"
	testUserID     = "112233445566778899"
	testCustomerID = "customer"
	// C1 sends this placeholder as the grant ID when no connector grant ID is on file.
	unknownGrantID = "🧸_UNKNOWN_GRANT_ID"
)

type fakeAssignment struct {
	ID           int64
	RoleID       int64
	AssignedTo   string
	AssigneeType string
}

// fakeRoleAPI is a minimal in-memory Directory API role-assignment backend.
type fakeRoleAPI struct {
	mu             sync.Mutex
	assignments    map[string]fakeAssignment // by assignment ID
	deleted        []string
	listQueries    []string
	listStatus     int // when non-zero, list requests fail with this status
	insertConflict bool
}

func (f *fakeRoleAPI) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		const prefix = "/admin/directory/v1/customer/" + testCustomerID + "/roleassignments"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, prefix), "/")
		switch {
		case r.Method == http.MethodDelete && rest != "":
			if _, ok := f.assignments[rest]; !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"Not Found"}}`))
				return
			}
			delete(f.assignments, rest)
			f.deleted = append(f.deleted, rest)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && rest == "":
			f.listQueries = append(f.listQueries, r.URL.RawQuery)
			if f.listStatus != 0 {
				w.WriteHeader(f.listStatus)
				_, _ = w.Write([]byte(`{"error":{"message":"injected failure"}}`))
				return
			}
			roleID := r.URL.Query().Get("roleId")
			userKey := r.URL.Query().Get("userKey")
			items := []*directoryAdmin.RoleAssignment{}
			for _, a := range f.assignments {
				if roleID != "" && roleID != itoa(a.RoleID) {
					continue
				}
				if userKey != "" && userKey != a.AssignedTo {
					continue
				}
				items = append(items, &directoryAdmin.RoleAssignment{
					RoleAssignmentId: a.ID, RoleId: a.RoleID, AssignedTo: a.AssignedTo, AssigneeType: a.AssigneeType,
				})
			}
			_ = json.NewEncoder(w).Encode(&directoryAdmin.RoleAssignments{Items: items})
		case r.Method == http.MethodPost && rest == "":
			if f.insertConflict {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":{"code":409,"message":"Duplicate"}}`))
				return
			}
			var in directoryAdmin.RoleAssignment
			_ = json.NewDecoder(r.Body).Decode(&in)
			in.RoleAssignmentId = 999
			f.assignments["999"] = fakeAssignment{ID: 999, RoleID: in.RoleId, AssignedTo: in.AssignedTo, AssigneeType: "user"}
			_ = json.NewEncoder(w).Encode(&in)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusBadRequest)
		}
	}
}

func itoa(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func newFakeRoleBuilder(t *testing.T, f *fakeRoleAPI) *roleResourceType {
	t.Helper()
	if f.assignments == nil {
		f.assignments = map[string]fakeAssignment{}
	}
	server := httptest.NewServer(f.handler(t))
	t.Cleanup(server.Close)
	ds, err := directoryAdmin.NewService(context.Background(),
		option.WithEndpoint(server.URL+"/"),
		option.WithHTTPClient(server.Client()),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return roleBuilder(&gwclient.GoogleWorkspaceClient{RoleService: ds, RoleProvisioningService: ds}, testCustomerID)
}

func testRoleGrant(grantID string) *v2.Grant {
	return &v2.Grant{
		Id: grantID,
		Entitlement: &v2.Entitlement{
			Id:       "role:" + testRoleID + ":member",
			Resource: &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: testRoleID}},
		},
		Principal: &v2.Resource{Id: &v2.ResourceId{ResourceType: resourceTypeUser.Id, Resource: testUserID}},
	}
}

func hasAlreadyRevoked(annos annotations.Annotations) bool {
	return annos.Contains(&v2.GrantAlreadyRevoked{})
}

// TestRoleRevokeUnknownGrantIDRemovesAssignment reproduces CXP-1570: C1 sends the
// UnknownGrantId placeholder; the assignment must actually be deleted, not reported as
// already revoked.
func TestRoleRevokeUnknownGrantIDRemovesAssignment(t *testing.T) {
	f := &fakeRoleAPI{assignments: map[string]fakeAssignment{
		"555": {ID: 555, RoleID: 8109553237360641, AssignedTo: testUserID, AssigneeType: "user"},
		// Same role, different user: must not be touched.
		"556": {ID: 556, RoleID: 8109553237360641, AssignedTo: "other-user", AssigneeType: "user"},
	}}
	r := newFakeRoleBuilder(t, f)

	annos, err := r.Revoke(context.Background(), testRoleGrant(unknownGrantID))
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if hasAlreadyRevoked(annos) {
		t.Fatalf("Revoke reported GrantAlreadyRevoked while the assignment existed")
	}
	if len(f.deleted) != 1 || f.deleted[0] != "555" {
		t.Fatalf("expected only assignment 555 deleted, got %v", f.deleted)
	}
	if _, ok := f.assignments["556"]; !ok {
		t.Fatalf("other user's assignment was deleted")
	}
	if len(f.listQueries) != 1 || !strings.Contains(f.listQueries[0], "userKey="+testUserID) ||
		!strings.Contains(f.listQueries[0], "roleId="+testRoleID) {
		t.Fatalf("expected one lookup filtered by role and user, got %v", f.listQueries)
	}
}

// A stale numeric grant ID (404 on delete) must also fall back to a role+user lookup.
func TestRoleRevokeStaleGrantIDRemovesCurrentAssignment(t *testing.T) {
	f := &fakeRoleAPI{assignments: map[string]fakeAssignment{
		"777": {ID: 777, RoleID: 8109553237360641, AssignedTo: testUserID, AssigneeType: "user"},
	}}
	r := newFakeRoleBuilder(t, f)

	annos, err := r.Revoke(context.Background(), testRoleGrant("123"))
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if hasAlreadyRevoked(annos) {
		t.Fatalf("Revoke reported GrantAlreadyRevoked while an assignment existed")
	}
	if len(f.assignments) != 0 || len(f.deleted) != 1 || f.deleted[0] != "777" {
		t.Fatalf("expected assignment 777 deleted, remaining=%v deleted=%v", f.assignments, f.deleted)
	}
}

func TestRoleRevokeByGrantIDDeletesDirectly(t *testing.T) {
	f := &fakeRoleAPI{assignments: map[string]fakeAssignment{
		"555": {ID: 555, RoleID: 8109553237360641, AssignedTo: testUserID, AssigneeType: "user"},
	}}
	r := newFakeRoleBuilder(t, f)

	annos, err := r.Revoke(context.Background(), testRoleGrant("555"))
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if hasAlreadyRevoked(annos) || len(f.deleted) != 1 {
		t.Fatalf("expected direct delete, deleted=%v annos=%v", f.deleted, annos)
	}
	if len(f.listQueries) != 0 {
		t.Fatalf("expected no lookup when grant ID is valid, got %v", f.listQueries)
	}
}

// When the lookup confirms there is no assignment, the revoke is idempotent.
func TestRoleRevokeAlreadyRevoked(t *testing.T) {
	for _, grantID := range []string{unknownGrantID, "555"} {
		t.Run(grantID, func(t *testing.T) {
			f := &fakeRoleAPI{assignments: map[string]fakeAssignment{
				// Group assignment of the same role must not count as the user's.
				"900": {ID: 900, RoleID: 8109553237360641, AssignedTo: testUserID, AssigneeType: "group"},
			}}
			r := newFakeRoleBuilder(t, f)

			annos, err := r.Revoke(context.Background(), testRoleGrant(grantID))
			if err != nil {
				t.Fatalf("Revoke: %v", err)
			}
			if !hasAlreadyRevoked(annos) {
				t.Fatalf("expected GrantAlreadyRevoked")
			}
			if len(f.deleted) != 0 {
				t.Fatalf("expected nothing deleted, got %v", f.deleted)
			}
		})
	}
}

// If the assignment cannot be verified, the revoke must fail rather than report success.
func TestRoleRevokeLookupFailureIsError(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			f := &fakeRoleAPI{listStatus: status}
			r := newFakeRoleBuilder(t, f)

			annos, err := r.Revoke(context.Background(), testRoleGrant(unknownGrantID))
			if err == nil {
				t.Fatalf("expected error when lookup fails, got success (annos=%v)", annos)
			}
		})
	}
}

// A 409 on Grant must return the existing assignment's ID so C1 records a connector grant ID.
func TestRoleGrantConflictReturnsExistingAssignment(t *testing.T) {
	f := &fakeRoleAPI{insertConflict: true, assignments: map[string]fakeAssignment{
		"555": {ID: 555, RoleID: 8109553237360641, AssignedTo: testUserID, AssigneeType: "user"},
	}}
	r := newFakeRoleBuilder(t, f)
	g := testRoleGrant("")

	grants, annos, err := r.Grant(context.Background(), g.Principal, g.Entitlement)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if !annos.Contains(&v2.GrantAlreadyExists{}) {
		t.Fatalf("expected GrantAlreadyExists annotation")
	}
	if len(grants) != 1 || grants[0].GetId() != "555" {
		t.Fatalf("expected grant with existing assignment ID 555, got %v", grants)
	}
}

func TestRoleGrantCreatesAssignment(t *testing.T) {
	f := &fakeRoleAPI{}
	r := newFakeRoleBuilder(t, f)
	g := testRoleGrant("")

	grants, annos, err := r.Grant(context.Background(), g.Principal, g.Entitlement)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if annos.Contains(&v2.GrantAlreadyExists{}) {
		t.Fatalf("unexpected GrantAlreadyExists")
	}
	if len(grants) != 1 || grants[0].GetId() != "999" {
		t.Fatalf("expected grant ID 999, got %v", grants)
	}
}

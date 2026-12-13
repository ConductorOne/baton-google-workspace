package connector

import (
	"context"
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/duty"
	"github.com/conductorone/baton-sdk/pkg/duty/dutytest"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/stretchr/testify/require"
)

func roleEntitlements(t *testing.T, roleID, roleName string) []*v2.Entitlement {
	t.Helper()
	res, err := rs.NewRoleResource(roleName, resourceTypeRole, roleID, nil)
	require.NoError(t, err)
	ents, _, err := (&roleResourceType{resourceType: resourceTypeRole}).Entitlements(context.Background(), res, rs.SyncOpAttrs{})
	require.NoError(t, err)
	return ents
}

func dutiesOf(t *testing.T, e *v2.Entitlement) []*v2.DutyMapping {
	t.Helper()
	var found []*v2.DutyMappingsAnnotation
	for _, a := range e.GetAnnotations() {
		if a.MessageIs(&v2.DutyMappingsAnnotation{}) {
			ann := &v2.DutyMappingsAnnotation{}
			require.NoError(t, a.UnmarshalTo(ann))
			found = append(found, ann)
		}
	}
	require.LessOrEqual(t, len(found), 1)
	if len(found) == 0 {
		return nil
	}
	return found[0].GetMappings()
}

func TestRoleDutyMappingTable(t *testing.T) {
	require.Len(t, roleDutyMappings, 5)
	for name, ms := range roleDutyMappings {
		require.NotEmpty(t, ms, name)
		seen := map[string]bool{}
		for _, m := range ms {
			require.False(t, seen[m.Duty], "duplicate duty %s on %s", m.Duty, name)
			seen[m.Duty] = true
		}
		ann := &v2.DutyMappingsAnnotation{}
		ann.SetMappings(roleDutyMappingsFor(name))
		require.NoError(t, duty.Validate(ann), name)
		require.Len(t, ann.GetMappings(), len(ms))
	}
}

func TestRoleEntitlements_MappedRoles(t *testing.T) {
	for name, ms := range roleDutyMappings {
		ents := roleEntitlements(t, "123", name)
		require.Len(t, ents, 1)
		e := ents[0]
		dutytest.AssertEntitlement(t, e)
		got := dutiesOf(t, e)
		require.Len(t, got, len(ms), name)
		for i, m := range ms {
			require.Equal(t, m.Duty, got[i].GetDutyId())
			require.Equal(t, m.Description, got[i].GetDescription())
			if m.Inclusive {
				require.Equal(t, v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_INCLUSIVE, got[i].GetPrecision())
			} else {
				require.Equal(t, v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_EXACT, got[i].GetPrecision())
			}
		}
	}
}

func TestRoleEntitlements_FieldsUnchanged(t *testing.T) {
	e := roleEntitlements(t, "123", roleNameGroupsAdmin)[0]
	require.Equal(t, "role:123:member", e.GetId())
	require.Equal(t, "member", e.GetSlug())
	require.Equal(t, roleNameGroupsAdmin+" Role Member", e.GetDisplayName())
	require.Equal(t, "Has the "+roleNameGroupsAdmin+" role in Google Workspace", e.GetDescription())
	require.Len(t, e.GetGrantableTo(), 2)
	var v1 int
	for _, a := range e.GetAnnotations() {
		if a.MessageIs(&v2.V1Identifier{}) {
			v1++
		}
	}
	require.Equal(t, 1, v1)
}

func TestRoleEntitlements_Unmapped(t *testing.T) {
	for _, name := range []string{"_GROUPS_READER_ROLE", "_MOBILE_ADMIN_ROLE", "My custom role", "Super Admin", ""} {
		e := roleEntitlements(t, "9", name)[0]
		require.Nil(t, dutiesOf(t, e), name)
		for _, a := range e.GetAnnotations() {
			require.False(t, a.MessageIs(&v2.DutyMappingsAnnotation{}), name)
		}
	}
}

func TestRoleEntitlements_Conditions(t *testing.T) {
	ms := dutiesOf(t, roleEntitlements(t, "1", roleNameHelpDeskAdmin)[0])
	require.Len(t, ms, 1)
	require.Equal(t, dutyUserCredentialReset, ms[0].GetDutyId())
	require.NotEmpty(t, ms[0].GetDescription())

	ms = dutiesOf(t, roleEntitlements(t, "1", roleNameUserManagementAdmin)[0])
	require.Equal(t, dutyUserAccountCreate, ms[0].GetDutyId())
	require.Empty(t, ms[0].GetDescription())
}

package connector

import (
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/duty"
)

// Separation-of-duties IDs. Keep every duty ID in this one block so a rename
// is a one-file edit.
const (
	dutyUserAccountCreate     = "user_account.create"
	dutyUserCredentialReset   = "user_credential.reset" //nolint:gosec // duty ID, not a credential
	dutyGroupMembershipChange = "group_membership.change"
	dutyAdminRoleAssign       = "admin_role.assign"
	dutySecurityPolicyChange  = "security_policy.change"
	dutyAppIntegrationChange  = "app_integration.change"
)

// For roles with isSystemRole set by Google, match the stable roleName from
// roles.list, which the connector uses as the resource's display name.
const (
	roleNameSuperAdmin          = "_SEED_ADMIN_ROLE"
	roleNameUserManagementAdmin = "_USER_MANAGEMENT_ADMIN_ROLE"
	roleNameHelpDeskAdmin       = "_HELP_DESK_ADMIN_ROLE"
	roleNameGroupsAdmin         = "_GROUPS_ADMIN_ROLE"
)

// Not covered, deliberately:
//   - Super Admin is only given the duties the research lists for it by name;
//     it has no "full access" marker in the SDK. role_definition.change needs
//     role privileges, which are not synced.
//   - Groups Editor, Multi-party approval Admin and Directory Sync Admin: their
//     system role names are not verified, so they are not matched.
//   - Approval duties require tenant multi-party approval settings, which
//     aren't synced. Marketplace service settings don't establish that
//     Services Admin can change SSO, provisioning, federation or credentials.
//   - Group owners and managers, assignment scope (org unit) and custom roles
//     need data the connector does not read.
//
// The role's member entitlement doesn't say which scope a user holds the role at, so
// user-admin duties may be over-reported for org-unit assignments. With use-scoped-roles, each
// role assignment binding carries the same duties, scoped to its organization or org unit.

type roleDutyMapping struct {
	Duty      string
	Inclusive bool
	// Description optionally states a condition on the duty; empty for none.
	Description string
}

const (
	condNonAdminUsers = "Applies only to non-administrator users. May be limited to specific organizational units."
	condOrgUnit       = "May be limited to specific organizational units."
)

var roleDutyMappings = map[string][]roleDutyMapping{
	roleNameSuperAdmin: {
		{dutyAdminRoleAssign, true, ""},
		{dutyUserAccountCreate, true, ""},
		{dutyUserCredentialReset, true, ""},
		{dutyGroupMembershipChange, true, ""},
		{dutySecurityPolicyChange, true, ""},
		{dutyAppIntegrationChange, true, ""},
	},
	roleNameGroupsAdmin: {
		{dutyGroupMembershipChange, true, ""},
	},
	roleNameUserManagementAdmin: {
		{dutyUserAccountCreate, true, condOrgUnit},
		{dutyUserCredentialReset, true, condNonAdminUsers},
	},
	roleNameHelpDeskAdmin: {
		{dutyUserCredentialReset, false, condNonAdminUsers},
	},
}

// roleDutyMappingsFor returns mappings in table order for a verified system
// role name. Unmapped system roles return nil.
func roleDutyMappingsFor(roleName string) []*v2.DutyMapping {
	var rv []*v2.DutyMapping
	for _, m := range roleDutyMappings[roleName] {
		var desc []string
		if m.Description != "" {
			desc = []string{m.Description}
		}
		if m.Inclusive {
			rv = append(rv, duty.Inclusive(m.Duty, desc...))
		} else {
			rv = append(rv, duty.Exact(m.Duty, desc...))
		}
	}
	return rv
}

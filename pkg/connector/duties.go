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
	dutySecurityPolicyApprove = "security_policy.approve"
	dutyAppIntegrationChange  = "app_integration.change"
)

// Prebuilt administrator roles are identified by the stable system role name
// the Admin SDK returns in roles.list (roleName), which the connector uses as
// the role resource's display name. Custom roles cannot start with an
// underscore-prefixed system name, and are left unannotated: the connector
// does not keep role privileges, so their duties cannot be derived.
const (
	roleNameSuperAdmin          = "_SEED_ADMIN_ROLE"
	roleNameUserManagementAdmin = "_USER_MANAGEMENT_ADMIN_ROLE"
	roleNameHelpDeskAdmin       = "_HELP_DESK_ADMIN_ROLE"
	roleNameGroupsAdmin         = "_GROUPS_ADMIN_ROLE"
	roleNameServicesAdmin       = "_SERVICES_ADMIN_ROLE"
)

// Not covered, deliberately:
//   - Super Admin is only given the duties the research lists for it by name;
//     it has no "full access" marker in the SDK. role_definition.change needs
//     role privileges, which are not synced.
//   - Groups Editor, Multi-party approval Admin and Directory Sync Admin: their
//     system role names are not verified, so they are not matched.
//   - Group owners and managers, assignment scope (org unit) and custom roles
//     need data the connector does not read.
//
// Org-unit scope of role assignments is not read, so user-admin duties may be
// over-reported for scoped assignments.

type roleDutyMapping struct {
	Duty      string
	Inclusive bool
	// Description optionally states a condition on the duty; empty for none.
	Description string
}

const (
	condNonAdminUsers = "Applies only to non-administrator users, and possibly only within one organizational unit."
	condMPAOn         = "Applies only when multi-party approval is turned on."
	condMarketplace   = "Applies only to Marketplace apps; Google does not document whether SAML apps are covered."
)

var roleDutyMappings = map[string][]roleDutyMapping{
	roleNameSuperAdmin: {
		{dutyAdminRoleAssign, true, ""},
		{dutyUserAccountCreate, true, ""},
		{dutyUserCredentialReset, true, ""},
		{dutyGroupMembershipChange, true, ""},
		{dutySecurityPolicyChange, true, ""},
		{dutyAppIntegrationChange, true, ""},
		{dutySecurityPolicyApprove, true, condMPAOn},
	},
	roleNameGroupsAdmin: {
		{dutyGroupMembershipChange, true, ""},
	},
	roleNameUserManagementAdmin: {
		{dutyUserAccountCreate, false, ""},
		{dutyUserCredentialReset, false, condNonAdminUsers},
	},
	roleNameHelpDeskAdmin: {
		{dutyUserCredentialReset, false, condNonAdminUsers},
	},
	roleNameServicesAdmin: {
		{dutyAppIntegrationChange, false, condMarketplace},
	},
}

// roleDutyMappingsFor returns the duty mappings for the role with the given
// system role name, in table order. Unknown and custom roles return nil.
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

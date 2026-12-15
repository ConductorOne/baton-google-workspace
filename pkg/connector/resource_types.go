package connector

import (
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
)

func capabilityPermissions(perms ...string) *v2.CapabilityPermissions {
	cp := &v2.CapabilityPermissions{}
	for _, p := range perms {
		cp.Permissions = append(cp.Permissions, &v2.CapabilityPermission{Permission: p})
	}
	return cp
}

func v1AnnotationsWithPermissions(resourceTypeID string, perms *v2.CapabilityPermissions) annotations.Annotations {
	annos := v1AnnotationsForResourceType(resourceTypeID)
	annos.Update(perms)
	return annos
}

var (
	resourceTypeRole = &v2.ResourceType{
		Id:          "role",
		DisplayName: "role",
		Traits:      []v2.ResourceType_Trait{v2.ResourceType_TRAIT_ROLE},
		Annotations: v1AnnotationsWithPermissions("role", capabilityPermissions(
			"admin.directory.rolemanagement",
			"admin.directory.domain.readonly",
		)),
	}
	resourceTypeGroup = &v2.ResourceType{
		Id:          "group",
		DisplayName: "Group",
		Traits:      []v2.ResourceType_Trait{v2.ResourceType_TRAIT_GROUP},
		Annotations: v1AnnotationsWithPermissions("group", capabilityPermissions(
			"admin.directory.group",
			"admin.directory.group.member",
			"admin.directory.domain.readonly",
			// Requested at runtime by getGroupsSettingsService for
			// modify_group_settings; previously undeclared here, causing the
			// action to fail silently.
			"apps.groups.settings",
		)),
	}
	resourceTypeUser = &v2.ResourceType{
		Id:          "user",
		DisplayName: displayUser,
		Traits: []v2.ResourceType_Trait{
			v2.ResourceType_TRAIT_USER,
		},
		Annotations: v1AnnotationsWithPermissions("user", capabilityPermissions(
			// Write scope: the user resource supports provisioning (create/delete)
			// and write actions (update_user_profile, update_user, make_admin), so
			// the declared capability must request admin.directory.user, not the
			// read-only variant. The write scope subsumes read.
			//
			// admin.directory.user.alias.readonly removed: unused, dropped per
			// least-privilege.
			"admin.directory.user",
			"admin.directory.domain.readonly",
			// Requested at runtime by getDataTransferService for
			// transfer_user_drive_files/transfer_user_calendar; previously
			// undeclared here, causing them to fail silently.
			"admin.datatransfer",
		)),
	}
	resourceTypeEnterpriseApplication = &v2.ResourceType{
		Id:          "enterprise_application",
		DisplayName: "Enterprise Application",
		Traits:      []v2.ResourceType_Trait{v2.ResourceType_TRAIT_APP},
		Annotations: annotations.New(
			capabilityPermissions(
				"admin.directory.user.readonly",
				"admin.directory.user.security",
				"admin.reports.audit.readonly",
				"cloud-identity.inboundsso.readonly",
			),
		),
	}

	// The organization, org unit and role assignment types are synced only with use-scoped-roles.
	// The organization is the CUSTOMER scope and the root org unit (/); org_unit holds only the
	// org units below it, as orgunits.list returns them.
	resourceTypeOrganization = &v2.ResourceType{
		Id:          "organization",
		DisplayName: "Organization",
		Annotations: annotations.New(
			&v2.SkipEntitlementsAndGrants{},
			capabilityPermissions("admin.directory.user.readonly"),
		),
	}
	resourceTypeOrgUnit = &v2.ResourceType{
		Id:          "org_unit",
		DisplayName: "Org Unit",
		Annotations: annotations.New(
			&v2.SkipEntitlementsAndGrants{},
			capabilityPermissions("admin.directory.orgunit.readonly", "admin.directory.user.readonly"),
		),
	}
	resourceTypeRoleAssignment = &v2.ResourceType{
		Id:          "role_assignment",
		DisplayName: "Role Assignment",
		Traits:      []v2.ResourceType_Trait{v2.ResourceType_TRAIT_SCOPE_BINDING},
		Annotations: annotations.New(capabilityPermissions(
			"admin.directory.rolemanagement",
			"admin.directory.orgunit.readonly",
			"admin.directory.user.readonly",
		)),
	}
)

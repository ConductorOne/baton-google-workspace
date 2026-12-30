## Connector capabilities

1. What resources does the connector sync?
   - **Users** (`user`) — All Google Workspace users via the Admin SDK Directory API (`users.list`, projection `full`), including status (active/suspended), primary and alias emails, name, organizational unit, manager relation, recovery email/phone, and custom-schema attribute values.
   - **Groups** (`group`) — All Google Groups via the Directory API (`groups.list`, `members.list`). Each group exposes a `member` entitlement representing membership (granted to users and nested groups).
   - **Roles** (`role`) — All admin roles via the Directory API role-management endpoints (`roles.list`, `roleAssignments.list`). Each role exposes a `member` entitlement representing role assignment (granted to users and groups). With `use-scoped-roles`, roles have no entitlement or grants of their own; see the scoped types below.
   - **Organization** (`organization`), **Org Units** (`org_unit`), **Role Assignments** (`role_assignment`) — only with `use-scoped-roles` (needs `admin.directory.orgunit.readonly`). One organization resource (ID = the immutable customer ID; it is also the root org unit `/`, which Google stores as `CUSTOMER` scope and `orgunits.list` leaves out), one per org unit below the root (`orgunits.list` `type=ALL`, bare ID without `id:`), and a scope binding (`TRAIT_SCOPE_BINDING`) per role and scope that someone holds the role at: `<roleId>-<customerId>` (immutable customer ID) or `<roleId>-<orgUnitId>`, the ID C1 builds when it provisions a role at a scope with no synced binding. Each binding has an `assigned` entitlement held by users and groups (group grants are `GrantExpandable`) and grantable only to users, carrying the role's duties for system roles. Bindings exist only where the role is assigned, as in the GCP and Azure connectors.
   - **Enterprise Applications** (`enterprise_application`) — SAML/OIDC apps discovered via the Cloud Identity API and OAuth apps discovered via per-user token listing (`tokens.list`). Each application exposes an assignment entitlement granted to users. **Read-only** (no provisioning).

2. Can the connector provision any resources? If so, which ones?

   Yes:
   - **Create/Delete user accounts** — via Directory API `users.insert` and `users.delete`. New accounts are created with a generated random password.
   - **Grant/Revoke group membership** — via Directory API `members.insert` and `members.delete`.
   - **Grant/Revoke role assignment** — via Directory API `roleAssignments.insert` and `roleAssignments.delete`; Revoke first finds the assignment with `roleAssignments.list` by `userKey`.
     - Grant always creates a `CUSTOMER`-scoped (organization-wide) assignment. Google allows one per user and role and returns 409 on a second; the connector then returns `GrantAlreadyExists` with no grant (Revoke doesn't need the assignment ID). Org-unit-scoped (`ORG_UNIT`) assignments don't block it.
     - Revoke ignores the grant ID: C1 may send none (empty, `sdkGrant.UnknownGrantId`, or a random KSUID), and a real one can name any of the user's assignments of the role (see the c1z note below). It lists the user's direct assignments of the role and deletes the `CUSTOMER` one; `ORG_UNIT` assignments are never deleted. No assignment returns `GrantAlreadyRevoked`; only `ORG_UNIT` ones fail with `FailedPrecondition`, listing them. A user deleted in Google still resolves (the lookup returns no assignments, so the revoke returns `GrantAlreadyRevoked`); a user ID Google doesn't recognize at all gets 400 `Invalid User Id`, which is also treated as `GrantAlreadyRevoked`.
     - Sync emits one grant per assignment, but the c1z keeps one grant per (entitlement, principal), so a user holding a role at several scopes appears once, with one of the assignment IDs. Revoking it removes only the `CUSTOMER` one, and if `ORG_UNIT` ones remain the next sync reports the role again. Org-unit scope is not modeled without `use-scoped-roles`.
     - With `use-scoped-roles`, Grant/Revoke act on a `role_assignment` binding: Grant inserts the assignment at the binding's scope (`CUSTOMER`, or `ORG_UNIT` + `orgUnitId`); a 409 returns `GrantAlreadyExists` only once the user's direct assignment at that scope is found (conditional or not, as in baton-azure), and is otherwise `FailedPrecondition` (retry). A role the user holds only through a group doesn't conflict: Google creates the direct assignment alongside it. A 412 at an org unit (a role with privileges that can't be scoped there) is `FailedPrecondition`, and so is the 503 Google returns for a super admin role at an org unit. Revoke ignores the grant ID, as in baton-azure: it looks up the user's direct assignment at the binding's scope and deletes it, conditional or not. None, or 400 `Invalid User Id`, returns `GrantAlreadyRevoked`. An assignment's `condition` goes on its grant as `GrantMetadata` (as in baton-azure); C1's grant import doesn't read it, so C1 shows a conditional assignment as the plain role, and C1 doesn't send it back on revoke. Group principals are rejected, as on the role builder.
   - **Create/Delete groups** — creation via the `create_group` connector action (Directory API `groups.insert`); deletion via Directory API `groups.delete`.

   In addition, the connector ships a set of **connector actions** (custom operations invoked on demand from C1 automations):

   | Action | API endpoint(s) | Purpose |
   | --- | --- | --- |
   | `update_user_status` / `disable_user` / `enable_user` | `users.update` | Suspend / activate a user (idempotent) |
   | `update_user_profile` | `users.patch` (`users.update` when an `employee_id` or `addresses` change reduces the number of entries in that list on the account) | Partial profile update: name, recovery details, Employee Information (department, job title, cost center, employee ID, employee type), manager relation, addresses (the provided JSON array replaces the user's full address list), custom-schema values. An empty/invalid `manager_email` is skipped (not applied, reported via the `skipped_fields` return field) rather than failing the whole call, as long as another provided field is valid. |
   | `update_user` | `users.patch` (`users.update` when an `employee_id` or `addresses` change reduces the number of entries in that list on the account) | Profile update from a `user_profile` JSON object (same fields as `update_user_profile`); consumed by C1 push rules for automated profile sync. Same `manager_email` partial-success behavior as `update_user_profile`. |
   | `update_user_manager` | `users.update` | Set the user's `manager` relation |
   | `make_admin` | `users.makeAdmin` | Promote/demote a user to/from super administrator |
   | `change_user_org_unit` | `users.update` | Move a user to a different organizational unit |
   | `change_user_primary_email` | `users.update` | Change a user's primary email address |
   | `offboarding_profile_update` | `users.patch` | Remove from GAL, clear recovery details, delete addresses/phones, optionally archive |
   | `sign_out_user` | `users.signOut` | Sign the user out of all sessions and reset sign-in cookies |
   | `delete_all_oauth_tokens` | `tokens.delete` | Revoke all third-party app authorizations |
   | `delete_all_application_passwords` | `asps.delete` | Delete all app-specific passwords |
   | `transfer_user_drive_files` | Data Transfer API | Transfer Google Drive ownership to another user |
   | `transfer_user_calendar` | Data Transfer API | Transfer Google Calendar data to another user |
   | `create_group` | `groups.insert` | Create a new Google Group |
   | `modify_group_settings` | Groups Settings API | Update settings of an existing group |

   **Custom schemas:** the profile-update actions (`update_user_profile`, `update_user`) can write values into custom-schema attributes via the Directory API `customSchemas` field. The connector only **sets values**; the schema **definitions must already exist** in the Workspace tenant (managed by the customer in Admin Console — the connector does not create or delete schema definitions and does not request the `admin.directory.userschema` scope).

3. Does the connector support anything beyond scheduled full syncs?

   Yes:
   - **Targeted sync** — users, groups, and roles can each be fetched and refreshed individually by their native Google Workspace ID, without waiting for the next scheduled full sync (e.g. to verify current access during an access request or review).
   - **Event feeds** — the connector streams near-real-time activity from the Google Admin Reports API between full syncs: user sign-in/app usage events (for accurate last-login tracking) and admin audit events (group/user membership changes). The usage and admin audit feeds require the `admin.reports.audit.readonly` scope; if it's missing, those feeds surface an error at sync time rather than being silently skipped. SAML and Google-login usage events are additionally gated on the Reports service being available and are omitted (not errored) if it isn't.

## Connector credentials

1. What credentials or information are needed to set up the connector?

   | Flag | Env Var | Description | Required |
   | --- | --- | --- | --- |
   | `--credentials-json-file-path` | `BATON_CREDENTIALS_JSON_FILE_PATH` | Path to the Google service-account JSON key file. Mutually exclusive with `--credentials-json`. | With service account key (default): one of the two |
   | `--credentials-json` | `BATON_CREDENTIALS_JSON` | Service-account JSON credentials inline. Mutually exclusive with the file path. | With service account key (default): one of the two |
   | `--administrator-email` | `BATON_ADMINISTRATOR_EMAIL` | Super-admin email the service account impersonates via domain-wide delegation (the delegation `subject`). | Yes |
   | `--customer-id` | `BATON_CUSTOMER_ID` | Google Workspace customer ID. | Yes |
   | `--domain` | `BATON_DOMAIN` | Primary domain to sync. If omitted, all available domains are synced. | No |
   | `--auth-method` | `BATON_AUTH_METHOD` | `service-account-key` (default) or `workload-identity-c1`. Workload identity needs no JSON key and works only on the ConductorOne-hosted runtime, which supplies the token. | No |
   | `--workload-identity-provider` | `BATON_WORKLOAD_IDENTITY_PROVIDER` | Workload identity only: the Google workload identity pool provider that trusts the ConductorOne issuer, `projects/<project number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>`. | With workload identity |
   | `--service-account-email` | `BATON_SERVICE_ACCOUNT_EMAIL` | Workload identity only: the service account with domain-wide delegation. Grant Service Account Token Creator on it to this connector's subject, not to the whole pool. | With workload identity |
   | `--use-scoped-roles` | `BATON_USE_SCOPED_ROLES` | Sync admin role assignments per scope (organization or org unit) as `role_assignment` scope bindings instead of as role membership. Needs `admin.directory.orgunit.readonly`. In C1, shown only on the hosted (deployed) runtime; the in-process builtin schema doesn't include it. | No |

2. For each item in the list above:

   ### How to obtain the credentials (step by step)

   The connector authenticates as a **Google Cloud service account** with **domain-wide delegation**, impersonating a Workspace super admin. A user with the **Super Admin** role in Google Workspace must perform this setup.

   **Step 1: Create a Google Cloud project**

   Sign in to [https://console.cloud.google.com](https://console.cloud.google.com) and create a new project (e.g. "C1 Integration").

   **Step 2: Enable the required APIs**

   In **APIs & Services > Library**, enable:
   - **Admin SDK API** (required — Directory + Reports)
   - **Cloud Identity API** (used to resolve SAML app IDs to stable identifiers)
   - **Groups Settings API** (optional — only needed for the `modify_group_settings` action)

   **Step 3: Create a service account and JSON key**

   In **APIs & Services > Credentials**, create a service account, then under **Keys > Add key > Create new key**, choose **JSON** and download the file. This file is the value for `--credentials-json-file-path`. Note the service account's **Unique ID (Client ID)** — you need it for delegation.

   **Step 4: Authorize domain-wide delegation**

   In [https://admin.google.com](https://admin.google.com) as Super Admin, go to **Security > Access and data control > API Controls > Manage Domain Wide Delegation > Add new**. Enter the service account's **Client ID** and the OAuth scopes (see table below).

   **Step 5: Collect the remaining values**

   - **Customer ID** — Admin Console > **Account > Account settings** (`--customer-id`).
   - **Administrator email** — a super-admin email the service account will impersonate (`--administrator-email`).
   - **Primary domain** — Admin Console > **Account > Domains > Manage Domains** (`--domain`, optional).

   ### Required scopes

   Authorize these scopes on the service account's domain-wide delegation.

   **Read-only (sync only):**

   | Scope | Purpose |
   | --- | --- |
   | `admin.directory.domain.readonly` | Identify the primary domain |
   | `admin.directory.group.readonly` | Sync groups |
   | `admin.directory.group.member.readonly` | Sync group membership |
   | `admin.directory.rolemanagement.readonly` | Sync roles and assignments |
   | `admin.directory.user.readonly` | Sync users |
   | `admin.reports.audit.readonly` | Sync usage/admin events (incremental sync) |
   | `admin.directory.user.security` | Discover OAuth apps via per-user token listing |
   | `cloud-identity.inboundsso.readonly` | (Optional) Resolve SAML app IDs to stable identifiers |
   | `admin.directory.orgunit.readonly` | (Optional, only with `use-scoped-roles`) Sync org units for scoped role assignments; with it missing and the flag on, the role assignment sync fails naming the scope |

   **Read/Write (sync + provisioning + actions):** all of the above (with the write variants below) plus:

   | Scope | Purpose |
   | --- | --- |
   | `admin.directory.user` | Create/delete/update users; profile and custom-schema updates; `makeAdmin` |
   | `admin.directory.group` | Provision groups |
   | `admin.directory.group.member` | Manage group membership |
   | `admin.directory.rolemanagement` | Manage role assignments |
   | `admin.datatransfer` | Transfer Drive/Calendar data between users |
   | `admin.directory.user.security` | Sign out users, delete OAuth tokens / app passwords |
   | `apps.groups.settings` | Edit group settings (`modify_group_settings`) |

   > Setting custom-schema **values** uses `admin.directory.user`. Managing schema **definitions** (`admin.directory.userschema`) is intentionally out of scope — the connector assumes definitions already exist in the tenant.

   ### API documentation

   - Admin SDK Directory API: https://developers.google.com/workspace/admin/directory/reference/rest
   - Users: `patch` — https://developers.google.com/workspace/admin/directory/reference/rest/v1/users/patch
   - Users: `update` — https://developers.google.com/workspace/admin/directory/reference/rest/v1/users/update
   - Users: `makeAdmin` — https://developers.google.com/workspace/admin/directory/reference/rest/v1/users/makeAdmin
   - Custom schemas: https://developers.google.com/workspace/admin/directory/reference/rest/v1/schemas
   - Reports API (audit/usage events): https://developers.google.com/workspace/admin/reports/reference/rest
   - Data Transfer API: https://developers.google.com/workspace/admin/data-transfer/reference/rest
   - Groups Settings API: https://developers.google.com/workspace/admin/groups-settings/v1/reference/groups
   - Cloud Identity API: https://cloud.google.com/identity/docs/reference/rest

   ### Rate limits

   The Admin SDK Directory API enforces per-project and per-user quotas (default ~2,400 queries/minute/project for the Directory API). Throttling can arrive as `429`, or as `403` with reason `userRateLimitExceeded` (a per-user, per-100-second window); the connector classifies both, along with `5xx` responses, as retryable, and the Baton SDK's sync-phase retryer backs off and retries. A `403` with reason `quotaExceeded` is only retried when it carries per-minute rate evidence (for example the Reports API's "Request rate higher than configured.", or a per-minute `quota_unit`/`quota_limit`/`quota_metric`); it's then classified as `Unavailable` with a 60-second wait hint. A `quotaExceeded` without that evidence, or tied to a daily/allocation quota, won't clear within a retry window and the sync-phase retryer has no attempt-count ceiling, so it's still surfaced as `PermissionDenied` to point at the real (quota/configuration) cause.

   The Reports API `activities.list` filter queries (user, event or `filters` scoped) share a separate per-project quota of 250 queries/minute (https://developers.google.com/workspace/admin/reports/v1/limits). Other workloads using the same Google Cloud project count against it. When it's hit, the connector waits at least 12 seconds (or Google's `RetryInfo` delay, up to one minute) before retrying, and reports the error as `Unavailable` if the limit persists.

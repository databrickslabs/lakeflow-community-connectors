"""Static schemas and table metadata for the LaunchDarkly connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

_STR = StringType()
_LONG = LongType()
_BOOL = BooleanType()

LINKS = MapType(
    _STR,
    StructType([StructField("href", _STR), StructField("type", _STR)]),
)
CLIENT_SIDE_AVAILABILITY = StructType(
    [
        StructField("usingMobileKey", _BOOL),
        StructField("usingEnvironmentId", _BOOL),
    ]
)
ACCESS = StructType(
    [
        StructField("denied", ArrayType(StructType([StructField("action", _STR)]))),
        StructField("allowed", ArrayType(StructType([StructField("action", _STR)]))),
    ]
)

PROJECTS_SCHEMA = StructType(
    [
        StructField("_id", _STR),
        StructField("key", _STR),
        StructField("name", _STR),
        StructField("includeInSnippetByDefault", _BOOL),
        StructField("defaultClientSideAvailability", CLIENT_SIDE_AVAILABILITY),
        StructField("tags", ArrayType(_STR)),
        StructField("defaultReleasePipelineKey", _STR),
        StructField("_access", ACCESS),
        StructField("_links", LINKS),
    ]
)

# ``apiKey`` and ``mobileKey`` (SDK secrets) are intentionally not ingested.
# ``approvalSettings`` and ``resourceApprovalSettings`` are JSON strings
# (``resourceApprovalSettings`` has dynamic keys).
ENVIRONMENTS_SCHEMA = StructType(
    [
        StructField("project_key", _STR),
        StructField("_id", _STR),
        StructField("key", _STR),
        StructField("name", _STR),
        StructField("color", _STR),
        StructField("defaultTtl", _LONG),
        StructField("secureMode", _BOOL),
        StructField("defaultTrackEvents", _BOOL),
        StructField("requireComments", _BOOL),
        StructField("confirmChanges", _BOOL),
        StructField("tags", ArrayType(_STR)),
        StructField("critical", _BOOL),
        StructField("approvalSettings", _STR),
        StructField("resourceApprovalSettings", _STR),
        StructField("_access", ACCESS),
        StructField("_links", LINKS),
    ]
)

# Variation ``value`` is polymorphic JSON and ``customProperties`` has dynamic
# keys; both are carried as JSON strings.
FLAGS_SCHEMA = StructType(
    [
        StructField("project_key", _STR),
        StructField("key", _STR),
        StructField("name", _STR),
        StructField("kind", _STR),
        StructField("description", _STR),
        StructField("_version", _LONG),
        StructField("creationDate", _LONG),
        StructField("includeInSnippet", _BOOL),
        StructField("clientSideAvailability", CLIENT_SIDE_AVAILABILITY),
        StructField(
            "variations",
            ArrayType(
                StructType(
                    [
                        StructField("_id", _STR),
                        StructField("value", _STR),
                        StructField("valueHash", _LONG),
                        StructField("description", _STR),
                        StructField("name", _STR),
                    ]
                )
            ),
        ),
        StructField("temporary", _BOOL),
        StructField("tags", ArrayType(_STR)),
        StructField("maintainerId", _STR),
        StructField(
            "_maintainer",
            StructType(
                [
                    StructField("_id", _STR),
                    StructField("_links", LINKS),
                    StructField("firstName", _STR),
                    StructField("lastName", _STR),
                    StructField("role", _STR),
                    StructField("email", _STR),
                ]
            ),
        ),
        StructField("maintainerTeamKey", _STR),
        StructField(
            "_maintainerTeam",
            StructType(
                [
                    StructField("key", _STR),
                    StructField("name", _STR),
                    StructField("_links", LINKS),
                ]
            ),
        ),
        StructField("goalIds", ArrayType(_STR)),
        StructField("customProperties", _STR),
        StructField("archived", _BOOL),
        StructField("archivedDate", _LONG),
        StructField("deprecated", _BOOL),
        StructField("deprecatedDate", _LONG),
        StructField(
            "defaults",
            StructType(
                [
                    StructField("onVariation", _LONG),
                    StructField("offVariation", _LONG),
                ]
            ),
        ),
        StructField("_purpose", _STR),
        StructField(
            "migrationSettings",
            StructType(
                [
                    StructField("contextKind", _STR),
                    StructField("stageCount", _LONG),
                ]
            ),
        ),
        StructField("_links", LINKS),
    ]
)

MEMBERS_SCHEMA = StructType(
    [
        StructField("_id", _STR),
        StructField("firstName", _STR),
        StructField("lastName", _STR),
        StructField("email", _STR),
        StructField("role", _STR),
        StructField("_pendingInvite", _BOOL),
        StructField("_verified", _BOOL),
        StructField("_pendingEmail", _STR),
        StructField("customRoles", ArrayType(_STR)),
        StructField("mfa", _STR),
        StructField("excludedDashboards", ArrayType(_STR)),
        StructField("_lastSeen", _LONG),
        StructField("_lastSeenMetadata", StructType([StructField("tokenId", _STR)])),
        StructField(
            "_integrationMetadata",
            StructType(
                [
                    StructField("externalId", _STR),
                    StructField("externalStatus", _STR),
                    StructField("externalUrl", _STR),
                    StructField("lastChecked", _LONG),
                ]
            ),
        ),
        StructField(
            "teams",
            ArrayType(
                StructType(
                    [
                        StructField("key", _STR),
                        StructField("name", _STR),
                        StructField("customRoleKeys", ArrayType(_STR)),
                        StructField("_links", LINKS),
                    ]
                )
            ),
        ),
        StructField(
            "permissionGrants",
            ArrayType(
                StructType(
                    [
                        StructField("actionSet", _STR),
                        StructField("actions", ArrayType(_STR)),
                        StructField("resource", _STR),
                    ]
                )
            ),
        ),
        StructField("creationDate", _LONG),
        StructField("oauthProviders", ArrayType(_STR)),
        StructField("hasPassword", _BOOL),
        StructField("version", _LONG),
        StructField("mfaEnforced", _BOOL),
        StructField("mfaGracePeriodExpiresAt", _LONG),
        StructField("mfaGracePeriodPending", _BOOL),
        StructField("_links", LINKS),
    ]
)

AUDIT_LOG_SCHEMA = StructType(
    [
        StructField("_id", _STR),
        StructField("_accountId", _STR),
        StructField("date", _LONG),
        StructField(
            "accesses",
            ArrayType(
                StructType([StructField("action", _STR), StructField("resource", _STR)])
            ),
        ),
        StructField("kind", _STR),
        StructField("name", _STR),
        StructField("description", _STR),
        StructField("shortDescription", _STR),
        StructField("comment", _STR),
        StructField("relatedFlag", StructType([StructField("key", _STR)])),
        StructField("relatedExperiment", StructType([StructField("key", _STR)])),
        StructField("relatedAIConfig", StructType([StructField("key", _STR)])),
        StructField(
            "subject",
            StructType(
                [
                    StructField("_links", LINKS),
                    StructField("name", _STR),
                    StructField("avatarUrl", _STR),
                ]
            ),
        ),
        StructField(
            "member",
            StructType(
                [
                    StructField("_links", LINKS),
                    StructField("_id", _STR),
                    StructField("email", _STR),
                    StructField("firstName", _STR),
                    StructField("lastName", _STR),
                ]
            ),
        ),
        StructField(
            "token",
            StructType(
                [
                    StructField("_links", LINKS),
                    StructField("_id", _STR),
                    StructField("name", _STR),
                    StructField("ending", _STR),
                    StructField("serviceToken", _BOOL),
                ]
            ),
        ),
        StructField(
            "app",
            StructType(
                [
                    StructField("_links", LINKS),
                    StructField("_id", _STR),
                    StructField("isScim", _BOOL),
                    StructField("name", _STR),
                    StructField("iconUrl", _STR),
                    StructField("maintainerName", _STR),
                    StructField("isAgent", _BOOL),
                ]
            ),
        ),
        StructField("titleVerb", _STR),
        StructField("title", _STR),
        StructField(
            "target",
            StructType(
                [
                    StructField("_links", LINKS),
                    StructField("name", _STR),
                    StructField("resources", ArrayType(_STR)),
                ]
            ),
        ),
        StructField(
            "parent",
            StructType(
                [
                    StructField("_links", LINKS),
                    StructField("name", _STR),
                    StructField("resource", _STR),
                ]
            ),
        ),
        StructField("_links", LINKS),
    ]
)

TABLE_SCHEMAS = {
    "projects": PROJECTS_SCHEMA,
    "environments": ENVIRONMENTS_SCHEMA,
    "flags": FLAGS_SCHEMA,
    "members": MEMBERS_SCHEMA,
    "audit_log": AUDIT_LOG_SCHEMA,
}

TABLE_METADATA = {
    "projects": {"primary_keys": ["_id"], "ingestion_type": "snapshot"},
    "environments": {"primary_keys": ["project_key", "_id"], "ingestion_type": "snapshot"},
    "flags": {"primary_keys": ["project_key", "key"], "ingestion_type": "snapshot"},
    "members": {"primary_keys": ["_id"], "ingestion_type": "snapshot"},
    "audit_log": {
        "primary_keys": ["_id"],
        "cursor_field": "date",
        "ingestion_type": "append",
    },
}

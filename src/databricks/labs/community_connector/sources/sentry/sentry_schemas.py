"""Static schemas and metadata for the Sentry connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_S = StringType()
_B = BooleanType()
_L = LongType()
_T = TimestampType()


def _f(name, dtype):
    return StructField(name, dtype, True)


_STRINGS = ArrayType(_S)

_AVATAR = StructType([_f("avatarType", _S), _f("avatarUuid", _S), _f("avatarUrl", _S)])

_REF = StructType([_f("id", _S), _f("name", _S), _f("slug", _S)])

_PROJECT_BOOLS = [
    "hasSessions", "hasProfiles", "hasReplays", "hasFlags", "hasMinifiedStackTrace",
    "hasMonitors", "hasFeedbacks", "hasNewFeedbacks", "hasUserReports",
    "hasInsightsHttp", "hasInsightsDb", "hasInsightsAssets", "hasInsightsAppStart",
    "hasInsightsScreenLoad", "hasInsightsVitals", "hasInsightsCaches",
    "hasInsightsQueues", "hasInsightsAgentMonitoring", "hasInsightsMCP", "hasLogs",
    "hasTraceMetrics", "hasAiConversations",
]

PROJECTS_SCHEMA = StructType(
    [
        _f("id", _S),
        _f("slug", _S),
        _f("name", _S),
        _f("dateCreated", _T),
        _f("firstEvent", _T),
        _f("platform", _S),
        _f("isBookmarked", _B),
        _f("isMember", _B),
        _f("hasAccess", _B),
        _f("access", _STRINGS),
        _f("features", _STRINGS),
        _f("environments", _STRINGS),
        _f("status", _S),
        _f("color", _S),
        _f("isPublic", _B),
        _f("isInternal", _B),
        _f("firstTransactionEvent", _B),
        _f("platforms", _STRINGS),
        _f("team", _REF),
        _f("teams", ArrayType(_REF)),
        _f("latestRelease", StructType([_f("version", _S)])),
        _f("avatar", _AVATAR),
    ]
    + [_f(name, _B) for name in _PROJECT_BOOLS]
)

TEAMS_SCHEMA = StructType(
    [
        _f("id", _S),
        _f("slug", _S),
        _f("name", _S),
        _f("dateCreated", _T),
        _f("isMember", _B),
        _f("teamRole", _S),
        _f("flags", StructType([_f("idp:provisioned", _B)])),
        _f("access", _STRINGS),
        _f("hasAccess", _B),
        _f("isPending", _B),
        _f("memberCount", _L),
        _f("avatar", _AVATAR),
    ]
)

_LIFETIME = StructType(
    [_f("count", _L), _f("userCount", _L), _f("firstSeen", _T), _f("lastSeen", _T)]
)

ISSUES_SCHEMA = StructType(
    [
        _f("id", _S),
        _f("shortId", _S),
        _f("title", _S),
        _f("culprit", _S),
        _f("permalink", _S),
        _f("type", _S),
        _f("issueCategory", _S),
        _f("issueType", _S),
        _f("platform", _S),
        _f("level", _S),
        _f("logger", _S),
        _f("status", _S),
        _f("substatus", _S),
        _f("priority", _S),
        _f("priorityLockedAt", _T),
        _f("isPublic", _B),
        _f("isBookmarked", _B),
        _f("isSubscribed", _B),
        _f("hasSeen", _B),
        _f("isUnhandled", _B),
        _f("shareId", _S),
        _f("count", _L),
        _f("userCount", _L),
        _f("numComments", _L),
        _f("firstSeen", _T),
        _f("lastSeen", _T),
        _f("lifetime", _LIFETIME),
        _f("filtered", _LIFETIME),
        _f(
            "project",
            StructType([_f("id", _S), _f("name", _S), _f("slug", _S), _f("platform", _S)]),
        ),
        _f(
            "assignedTo",
            StructType([_f("type", _S), _f("id", _S), _f("name", _S), _f("email", _S)]),
        ),
        _f(
            "metadata",
            StructType(
                [
                    _f("title", _S),
                    _f("type", _S),
                    _f("value", _S),
                    _f("filename", _S),
                    _f("function", _S),
                ]
            ),
        ),
        _f("latestEventHasAttachments", _B),
        _f("matchingEventId", _S),
        _f("matchingEventEnvironment", _S),
        _f("seerFixabilityScore", DoubleType()),
    ]
)

_USER_REF = StructType(
    [_f("id", _S), _f("name", _S), _f("username", _S), _f("email", _S)]
)

RELEASES_SCHEMA = StructType(
    [
        _f("id", _L),
        _f("version", _S),
        _f("shortVersion", _S),
        _f("status", _S),
        _f(
            "versionInfo",
            StructType(
                [
                    _f("package", _S),
                    _f(
                        "version",
                        StructType(
                            [
                                _f("raw", _S),
                                _f("major", _L),
                                _f("minor", _L),
                                _f("patch", _L),
                                _f("pre", _S),
                                _f("buildCode", _S),
                            ]
                        ),
                    ),
                    _f("description", _S),
                    _f("buildHash", _S),
                ]
            ),
        ),
        _f("ref", _S),
        _f("url", _S),
        _f("dateReleased", _T),
        _f("dateCreated", _T),
        _f("newGroups", _L),
        _f("owner", _USER_REF),
        _f("commitCount", _L),
        _f("lastCommit", StructType([_f("id", _S), _f("message", _S), _f("dateCreated", _T)])),
        _f("deployCount", _L),
        _f(
            "lastDeploy",
            StructType(
                [
                    _f("id", _S),
                    _f("environment", _S),
                    _f("name", _S),
                    _f("url", _S),
                    _f("dateStarted", _T),
                    _f("dateFinished", _T),
                ]
            ),
        ),
        _f("authors", ArrayType(_USER_REF)),
        _f(
            "projects",
            ArrayType(
                StructType(
                    [
                        _f("id", _L),
                        _f("slug", _S),
                        _f("name", _S),
                        _f("newGroups", _L),
                        _f("platform", _S),
                        _f("platforms", _STRINGS),
                        _f("hasHealthData", _B),
                    ]
                )
            ),
        ),
        _f("firstEvent", _T),
        _f("lastEvent", _T),
        _f("userAgent", _S),
    ]
)

_EMAIL = StructType([_f("id", _S), _f("email", _S), _f("is_verified", _B)])

MEMBER_FLAGS = StructType(
    [
        _f("idp:provisioned", _B),
        _f("idp:role-restricted", _B),
        _f("sso:linked", _B),
        _f("sso:invalid", _B),
        _f("member-limit:restricted", _B),
        _f("partnership:restricted", _B),
    ]
)

MEMBERS_SCHEMA = StructType(
    [
        _f("id", _S),
        _f("email", _S),
        _f("name", _S),
        _f("orgRole", _S),
        _f("role", _S),
        _f("pending", _B),
        _f("expired", _B),
        _f("flags", MEMBER_FLAGS),
        _f("dateCreated", _T),
        _f("inviteStatus", _S),
        _f("inviterName", _S),
        _f("teams", _STRINGS),
        _f("teamRoles", ArrayType(StructType([_f("teamSlug", _S), _f("role", _S)]))),
        _f(
            "user",
            StructType(
                [
                    _f("id", _S),
                    _f("name", _S),
                    _f("username", _S),
                    _f("email", _S),
                    _f("avatarUrl", _S),
                    _f("isActive", _B),
                    _f("isSuspended", _B),
                    _f("hasPasswordAuth", _B),
                    _f("isManaged", _B),
                    _f("dateJoined", _T),
                    _f("lastLogin", _T),
                    _f("has2fa", _B),
                    _f("lastActive", _T),
                    _f("isSuperuser", _B),
                    _f("isStaff", _B),
                    _f("emails", ArrayType(_EMAIL)),
                    _f("avatar", _AVATAR),
                    _f("canReset2fa", _B),
                ]
            ),
        ),
    ]
)

TABLE_SCHEMAS = {
    "projects": PROJECTS_SCHEMA,
    "teams": TEAMS_SCHEMA,
    "issues": ISSUES_SCHEMA,
    "releases": RELEASES_SCHEMA,
    "organization_members": MEMBERS_SCHEMA,
}

TABLE_METADATA = {
    "projects": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "teams": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "organization_members": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "issues": {"primary_keys": ["id"], "cursor_field": "lastSeen", "ingestion_type": "cdc"},
    "releases": {"primary_keys": ["id"], "cursor_field": "dateCreated", "ingestion_type": "append"},
}

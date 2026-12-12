"""Static schemas, metadata and record shaping for the Netlify connector."""

import json

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SUPPORTED_TABLES = ["accounts", "sites", "deploys", "forms", "submissions"]


def _s(name: str) -> StructField:
    return StructField(name, StringType(), True)


def _b(name: str) -> StructField:
    return StructField(name, BooleanType(), True)


def _l(name: str) -> StructField:
    return StructField(name, LongType(), True)


def _t(name: str) -> StructField:
    return StructField(name, TimestampType(), True)


def _str_array(name: str) -> StructField:
    return StructField(name, ArrayType(StringType()), True)


_USAGE = StructType([_l("included"), _l("used")])

ACCOUNTS_SCHEMA = StructType(
    [
        _s("id"),
        _s("name"),
        _s("slug"),
        _s("type"),
        StructField(
            "capabilities",
            StructType(
                [
                    StructField("sites", _USAGE, True),
                    StructField("collaborators", _USAGE, True),
                ]
            ),
            True,
        ),
        _s("billing_name"),
        _s("billing_email"),
        _s("billing_details"),
        _s("billing_period"),
        _s("payment_method_id"),
        _s("type_name"),
        _s("type_id"),
        _str_array("owner_ids"),
        _str_array("roles_allowed"),
        _t("created_at"),
        _t("updated_at"),
    ]
)

DEPLOYS_SCHEMA = StructType(
    [
        _s("id"),
        _s("site_id"),
        _s("user_id"),
        _s("build_id"),
        _s("state"),
        _s("name"),
        _s("url"),
        _s("ssl_url"),
        _s("admin_url"),
        _s("deploy_url"),
        _s("deploy_ssl_url"),
        _s("screenshot_url"),
        _l("review_id"),
        _b("draft"),
        _str_array("required"),
        _str_array("required_functions"),
        _str_array("required_edge_functions"),
        _str_array("required_server"),
        _s("error_message"),
        _s("branch"),
        _s("commit_ref"),
        _s("commit_url"),
        _b("skipped"),
        _t("created_at"),
        _t("updated_at"),
        _t("published_at"),
        _s("title"),
        _s("context"),
        _b("locked"),
        _s("review_url"),
        _s("framework"),
        StructField(
            "function_schedules",
            ArrayType(StructType([_s("name"), _s("cron")])),
            True,
        ),
        _s("functions_region"),
        StructField(
            "functions_region_overrides",
            ArrayType(StructType([_s("name"), _s("region")])),
            True,
        ),
    ]
)

_BUILD_SETTINGS = StructType(
    [
        _l("id"),
        _s("provider"),
        _s("deploy_key_id"),
        _s("repo_path"),
        _s("repo_branch"),
        _s("dir"),
        _s("functions_dir"),
        _s("cmd"),
        _str_array("allowed_branches"),
        _b("public_repo"),
        _b("private_logs"),
        _s("repo_url"),
        _l("installation_id"),
        _b("stop_builds"),
    ]
)

SITES_SCHEMA = StructType(
    [
        _s("id"),
        _s("state"),
        _s("plan"),
        _s("name"),
        _s("custom_domain"),
        _str_array("domain_aliases"),
        _s("branch_deploy_custom_domain"),
        _s("deploy_preview_custom_domain"),
        _s("notification_email"),
        _s("url"),
        _s("ssl_url"),
        _s("admin_url"),
        _s("screenshot_url"),
        _t("created_at"),
        _t("updated_at"),
        _s("user_id"),
        _s("session_id"),
        _b("ssl"),
        _b("force_ssl"),
        _b("managed_dns"),
        _s("deploy_url"),
        StructField("published_deploy", DEPLOYS_SCHEMA, True),
        _s("account_id"),
        _s("account_name"),
        _s("account_slug"),
        _s("git_provider"),
        _s("deploy_hook"),
        # Free-form map of objects, stored as a JSON string.
        _s("capabilities"),
        StructField(
            "processing_settings",
            StructType([StructField("html", StructType([_b("pretty_urls")]), True)]),
            True,
        ),
        StructField("build_settings", _BUILD_SETTINGS, True),
        _s("id_domain"),
        _s("build_image"),
        _s("prerender"),
        _s("functions_region"),
        _b("prevent_non_git_prod_deploys"),
    ]
)

FORMS_SCHEMA = StructType(
    [
        _s("id"),
        _s("site_id"),
        _s("name"),
        _str_array("paths"),
        _l("submission_count"),
        # Free-form field descriptors, stored as a JSON string.
        _s("fields"),
        _t("created_at"),
    ]
)

SUBMISSIONS_SCHEMA = StructType(
    [
        _s("id"),
        _s("site_id"),
        _l("number"),
        _s("email"),
        _s("name"),
        _s("first_name"),
        _s("last_name"),
        _s("company"),
        _s("summary"),
        _s("body"),
        # Free-form submitted key/values, stored as a JSON string.
        _s("data"),
        _t("created_at"),
        _s("site_url"),
    ]
)

TABLE_SCHEMAS = {
    "accounts": ACCOUNTS_SCHEMA,
    "sites": SITES_SCHEMA,
    "deploys": DEPLOYS_SCHEMA,
    "forms": FORMS_SCHEMA,
    "submissions": SUBMISSIONS_SCHEMA,
}

TABLE_METADATA = {
    "accounts": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "sites": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "deploys": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "forms": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "submissions": {
        "primary_keys": ["id"],
        "cursor_field": "created_at",
        "ingestion_type": "append",
    },
}

# Sensitive fields that must never be persisted.
_DEPLOY_SENSITIVE = ("skew_protection_token",)
_SITE_SENSITIVE = ("password", "default_hooks_data")


def _json_or_none(value):
    return None if value is None else json.dumps(value, sort_keys=True)


def shape_deploy(record: dict) -> dict:
    """Drop sensitive deploy fields."""
    for key in _DEPLOY_SENSITIVE:
        record.pop(key, None)
    return record


def shape_site(record: dict) -> dict:
    """Drop sensitive site fields and JSON-encode free-form objects."""
    for key in _SITE_SENSITIVE:
        record.pop(key, None)
    build_settings = record.get("build_settings")
    if isinstance(build_settings, dict):
        build_settings.pop("env", None)
    if isinstance(record.get("published_deploy"), dict):
        shape_deploy(record["published_deploy"])
    if "capabilities" in record:
        record["capabilities"] = _json_or_none(record["capabilities"])
    return record


def shape_form(record: dict) -> dict:
    """JSON-encode the free-form field descriptors."""
    if "fields" in record:
        record["fields"] = _json_or_none(record["fields"])
    return record


def shape_submission(record: dict) -> dict:
    """JSON-encode the free-form submitted data."""
    if "data" in record:
        record["data"] = _json_or_none(record["data"])
    return record


SHAPERS = {
    "accounts": lambda record: record,
    "sites": shape_site,
    "deploys": shape_deploy,
    "forms": shape_form,
    "submissions": shape_submission,
}

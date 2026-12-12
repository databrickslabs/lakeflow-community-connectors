"""Static schemas and table metadata for the Front connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

_S = StringType()
_D = DoubleType()
_B = BooleanType()


def _f(name, dtype):
    return StructField(name, dtype, True)


# ``custom_fields`` values are heterogeneous, so the connector stores them as JSON strings.
_TEAMMATE_FIELDS = [
    _f("id", _S),
    _f("email", _S),
    _f("username", _S),
    _f("first_name", _S),
    _f("last_name", _S),
    _f("is_admin", _B),
    _f("is_available", _B),
    _f("is_blocked", _B),
    _f("type", _S),
    _f("custom_fields", _S),
]

_TAG_FIELDS = [
    _f("id", _S),
    _f("name", _S),
    _f("description", _S),
    _f("highlight", _S),
    _f("is_private", _B),
    _f("is_visible_in_conversation_lists", _B),
    _f("created_at", _D),
    _f("updated_at", _D),
]

TABLE_SCHEMAS: dict[str, StructType] = {
    "conversations": StructType(
        [
            _f("id", _S),
            _f("type", _S),
            _f("subject", _S),
            _f("status", _S),
            _f("status_id", _S),
            _f("status_category", _S),
            _f("ticket_ids", ArrayType(_S)),
            _f("assignee", StructType(_TEAMMATE_FIELDS)),
            _f(
                "recipient",
                StructType([_f("name", _S), _f("handle", _S), _f("role", _S)]),
            ),
            _f("tags", ArrayType(StructType(_TAG_FIELDS))),
            _f(
                "links",
                ArrayType(
                    StructType(
                        [
                            _f("id", _S),
                            _f("name", _S),
                            _f("type", _S),
                            _f("external_url", _S),
                            _f("custom_fields", _S),
                        ]
                    )
                ),
            ),
            _f("custom_fields", _S),
            _f("created_at", _D),
            _f("updated_at", _D),
            _f("waiting_since", _D),
            _f("is_private", _B),
            _f("is_closed", _B),
            _f(
                "scheduled_reminders",
                ArrayType(
                    StructType(
                        [_f("created_at", _D), _f("scheduled_at", _D), _f("updated_at", _D)]
                    )
                ),
            ),
            _f("description", _S),
            _f("due_at", _D),
            _f("metadata", StructType([_f("external_conversation_ids", ArrayType(_S))])),
        ]
    ),
    "contacts": StructType(
        [
            _f("id", _S),
            _f("name", _S),
            _f("description", _S),
            _f("avatar_url", _S),
            _f("links", ArrayType(_S)),
            _f(
                "groups",
                ArrayType(StructType([_f("id", _S), _f("name", _S), _f("is_private", _B)])),
            ),
            _f(
                "lists",
                ArrayType(StructType([_f("id", _S), _f("name", _S), _f("is_private", _B)])),
            ),
            _f(
                "handles",
                ArrayType(StructType([_f("handle", _S), _f("source", _S)])),
            ),
            _f("custom_fields", _S),
            _f("is_private", _B),
        ]
    ),
    "accounts": StructType(
        [
            _f("id", _S),
            _f("name", _S),
            _f("logo_url", _S),
            _f("description", _S),
            _f("domains", ArrayType(_S)),
            _f("external_id", _S),
            _f("custom_fields", _S),
            _f("created_at", _D),
            _f("updated_at", _D),
        ]
    ),
    "teammates": StructType(_TEAMMATE_FIELDS),
    "inboxes": StructType(
        [
            _f("id", _S),
            _f("name", _S),
            _f("is_private", _B),
            _f("is_public", _B),
            _f("custom_fields", _S),
        ]
    ),
    "tags": StructType(_TAG_FIELDS),
}

TABLE_METADATA: dict[str, dict] = {
    "conversations": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "accounts": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "contacts": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "teammates": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "inboxes": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "tags": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
}

# Static request parameters per table (conversations always asks for every status).
ALL_CONVERSATION_STATUSES = ["assigned", "unassigned", "archived", "trashed"]

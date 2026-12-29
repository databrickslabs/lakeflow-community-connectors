"""Static schemas, metadata and constants for the ClickUp connector."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

API_BASE = "https://api.clickup.com/api/v2"

TABLES = ["teams", "spaces", "folders", "lists", "tasks", "time_entries"]

_S = StringType()
_L = LongType()
_B = BooleanType()


def _struct(**fields):
    return StructType([StructField(name, typ, True) for name, typ in fields.items()])


USER = _struct(
    id=_L, username=_S, email=_S, color=_S, initials=_S, profilePicture=_S,
    role=_L, last_active=_S, date_joined=_S, date_invited=_S,
)
STATUS = _struct(id=_S, status=_S, type=_S, orderindex=_S, color=_S)
TAG = _struct(name=_S, tag_fg=_S, tag_bg=_S, creator=_L)
REF = _struct(id=_S, name=_S, access=_B, hidden=_B)

TEAMS_SCHEMA = _struct(
    id=_S, name=_S, color=_S, avatar=_S,
    members=ArrayType(_struct(user=USER)),
)

SPACES_SCHEMA = _struct(
    id=_S, name=_S, color=_S, private=_B, avatar=_S, admin_can_manage=_B,
    archived=_B, multiple_assignees=_B,
    statuses=ArrayType(STATUS),
    features=_S,
    team_id=_S,
)

FOLDERS_SCHEMA = _struct(
    id=_S, name=_S, orderindex=_S, override_statuses=_B, hidden=_B,
    space=_struct(id=_S, name=_S, access=_B),
    task_count=_S, archived=_B, permission_level=_S,
    statuses=ArrayType(STATUS),
    space_id=_S,
)

LISTS_SCHEMA = _struct(
    id=_S, name=_S, orderindex=_S, content=_S,
    status=_struct(status=_S, color=_S, hide_label=_B),
    priority=_struct(priority=_S, color=_S),
    assignee=USER,
    task_count=_L, due_date=_L, start_date=_L,
    folder=REF, space=REF,
    archived=_B, override_statuses=_B, permission_level=_S,
    space_id=_S, folder_id=_S,
)

TASKS_SCHEMA = _struct(
    id=_S, custom_id=_S, custom_item_id=_L, name=_S, text_content=_S,
    description=_S, markdown_description=_S,
    status=STATUS,
    orderindex=_S, date_created=_L, date_updated=_L, date_closed=_L, date_done=_L,
    archived=_B, creator=USER,
    assignees=ArrayType(USER), watchers=ArrayType(USER),
    tags=ArrayType(TAG),
    parent=_S, top_level_parent=_S,
    priority=_struct(id=_S, priority=_S, color=_S, orderindex=_S),
    due_date=_L, start_date=_L, points=DoubleType(), time_estimate=_L, time_spent=_L,
    custom_fields=ArrayType(_struct(
        id=_S, name=_S, type=_S, type_config=_S, date_created=_L,
        hide_from_guests=_B, value=_S, required=_B,
    )),
    team_id=_S, url=_S, permission_level=_S,
    list=REF, folder=REF, space=_struct(id=_S),
)

TIME_ENTRIES_SCHEMA = _struct(
    id=_S, wid=_S,
    task=_struct(
        id=_S, name=_S, custom_type=_S,
        status=_struct(status=_S, color=_S, type=_S, orderindex=_L),
    ),
    user=_struct(id=_L, username=_S, email=_S, color=_S, initials=_S, profilePicture=_S),
    billable=_B, start=_L, end=_L, duration=_L,
    description=_S, tags=ArrayType(TAG), source=_S, at=_L,
    task_location=_struct(list_id=_S, folder_id=_S, space_id=_S),
    task_url=_S,
)

TABLE_SCHEMAS = {
    "teams": TEAMS_SCHEMA,
    "spaces": SPACES_SCHEMA,
    "folders": FOLDERS_SCHEMA,
    "lists": LISTS_SCHEMA,
    "tasks": TASKS_SCHEMA,
    "time_entries": TIME_ENTRIES_SCHEMA,
}

TABLE_METADATA = {
    "teams": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "spaces": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "folders": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "lists": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "tasks": {"primary_keys": ["id"], "cursor_field": "date_updated", "ingestion_type": "cdc"},
    "time_entries": {"primary_keys": ["id"], "cursor_field": "start", "ingestion_type": "cdc"},
}

MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_BACKOFF = 60.0
REQUEST_TIMEOUT = 30
MAX_ERROR_BODY = 300
TASKS_PAGE_SIZE = 100

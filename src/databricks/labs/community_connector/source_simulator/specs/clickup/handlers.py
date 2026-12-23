"""ClickUp simulator handler: 0-based task paging and millisecond time filters."""

import json
from datetime import datetime
from urllib.parse import parse_qs, urlsplit

from requests import Response

PAGE_SIZE = 100


def _as_int(value):
    return int(value) if value not in (None, "") else None


def _epoch_ms(value):
    """Epoch ms from an int, a digit string or the ISO timestamps the simulator injects."""
    if isinstance(value, str) and not value.lstrip("-").isdigit():
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)
    return int(value)


def _tasks_page(records, query):
    """One 0-based page of tasks newer than ``date_updated_gt``, plus the ``last_page`` flag."""
    if "archived" in query:
        wanted = query["archived"] == "true"
        records = [r for r in records if bool(r.get("archived")) == wanted]
    updated_gt = _as_int(query.get("date_updated_gt"))
    if updated_gt is not None:
        records = [r for r in records if _epoch_ms(r["date_updated"]) > updated_gt]
    records = sorted(
        ({**r, "date_updated": _epoch_ms(r["date_updated"])} for r in records),
        key=lambda r: r["date_updated"],
    )
    page = int(query.get("page", "0"))
    batch = records[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]
    return batch, (page + 1) * PAGE_SIZE >= len(records)


def _entries_in_window(records, query):
    """Spread the time-independent corpus evenly inside the requested window."""
    start = _as_int(query.get("start_date")) or 0
    end = _as_int(query.get("end_date")) or start
    out = []
    for i, record in enumerate(records):
        moment = start + (i + 1) * (end - start) // (len(records) + 1)
        out.append({**record, "start": moment, "end": moment, "at": moment})
    return out


def list_records(prep, spec, corpus):
    """Serve ``tasks`` and ``time_entries``; parent ids in the path are ignored."""
    query = {k: v[0] for k, v in parse_qs(urlsplit(prep.url).query).items()}
    records = list(corpus.get(spec.corpus) or [])
    body = {}
    if spec.corpus == "tasks":
        records, body["last_page"] = _tasks_page(records, query)
    else:
        records = _entries_in_window(records, query)
    body[spec.response.wrapper.records_key] = records
    response = Response()
    response.status_code = 200
    response.headers["Content-Type"] = "application/json"
    response.encoding = "utf-8"
    response._content = json.dumps(body).encode("utf-8")  # pylint: disable=protected-access
    response.request = prep
    response.url = prep.url
    return response

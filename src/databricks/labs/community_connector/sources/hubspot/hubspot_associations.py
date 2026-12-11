"""Complete association batch reads with independent per-parent pagination.

The injected POST callback owns HTTP status handling, throttling and 429 retries.
This helper reconciles the returned protocol payload and never returns partial data.
"""

import time
from typing import Callable
from urllib.parse import quote

ASSOCIATION_BATCH_READ_SIZE = 1000
ASSOCIATION_MIN_INTERVAL_S = 0.11
ASSOCIATION_MAX_RETRIES = 5
ASSOCIATION_MAX_BACKOFF_S = 30.0
ASSOCIATION_MAX_PAGES_PER_PARENT = 10_000
ASSOCIATION_SAFE_ERROR_LABELS = frozenset({
    "VALIDATION_ERROR", "OBJECT_NOT_FOUND", "MISSING_SCOPES",
    "INVALID_AUTHENTICATION", "RATE_LIMITS", "INTERNAL_ERROR",
    "FORBIDDEN", "CONFLICT",
})
ASSOCIATION_TYPE_CATEGORIES = frozenset({
    "HUBSPOT_DEFINED", "INTEGRATOR_DEFINED", "USER_DEFINED", "WORK",
})


def _association_error_labels(errors: list) -> tuple[str, str]:
    """Emit only fixed diagnostic labels, never arbitrary API error text."""
    categories, codes = set(), set()

    def label(value):
        if isinstance(value, str) and value in ASSOCIATION_SAFE_ERROR_LABELS:
            return value
        return "UNKNOWN"

    for error in errors:
        if not isinstance(error, dict):
            categories.add("UNKNOWN")
            continue
        if "category" in error:
            categories.add(label(error["category"]))
        details = error.get("errors", [])
        if not isinstance(details, list):
            codes.add("UNKNOWN")
            continue
        for detail in details:
            if isinstance(detail, dict) and "code" in detail:
                codes.add(label(detail["code"]))
            elif not isinstance(detail, dict):
                codes.add("UNKNOWN")
    return "|".join(sorted(categories)) or "NONE", "|".join(sorted(codes)) or "NONE"


def _association_identifier(value, kind: str) -> str:
    # HubSpot may encode object IDs as JSON numbers or strings. Never coerce
    # booleans, nulls, containers or fractional numbers into plausible IDs.
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return str(value)
    if isinstance(value, str) and value and value.strip() == value:
        return value
    raise RuntimeError(f"Malformed HubSpot association {kind}")


def _association_id_order(value: str) -> tuple:
    """Order HubSpot's numeric IDs numerically (``9`` before ``10``)."""
    return (0, int(value), "") if value.isdigit() else (1, 0, value)


def _association_edge(kind: dict) -> tuple[int, str, str | None]:
    """Return a validated association type, category and optional label."""
    type_id = kind.get("typeId") if isinstance(kind, dict) else None
    if (
        not isinstance(kind, dict)
        or not isinstance(type_id, int)
        or isinstance(type_id, bool)
        or type_id < 0
        or kind.get("category") not in ASSOCIATION_TYPE_CATEGORIES
    ):
        raise RuntimeError("Malformed HubSpot association type")
    label = kind.get("label")
    if label in (None, ""):
        label = None
    elif not isinstance(label, str):
        raise RuntimeError("Malformed HubSpot association type")
    return kind["typeId"], kind["category"], label


def _association_next_cursor(result: dict):
    if "paging" not in result:
        return None
    paging = result["paging"]
    if not isinstance(paging, dict):
        raise RuntimeError("Malformed HubSpot association paging")
    if "next" not in paging:
        return None
    next_page = paging["next"]
    if not isinstance(next_page, dict) or "after" not in next_page:
        raise RuntimeError("Malformed HubSpot association next page")
    return _association_identifier(next_page["after"], "cursor")


class HubspotAssociations:
    """Read all associations for each requested parent, or raise."""

    def __init__(
        self,
        base_url: str,
        post: Callable[[str, str, dict, float], dict],
        sleep: Callable[[float], None] = time.sleep,
        *,
        get: Callable[[str, str, dict, float], dict] | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._post = post
        self._sleep = sleep
        self._get = get

    def read(
        self,
        from_type: str,
        to_type: str,
        parent_ids: list[str],
        *,
        with_types: bool = False,
    ) -> dict[str, list]:
        """Return unique target IDs (numeric order) or typed edges.

        Five additional attempts are allowed for each unresolved parent/page.
        Successful pages reset that budget, so legitimate page counts are unlimited.
        Non-COMPLETE batches are validated but their results are not committed.
        A COMPLETE batch with errors still commits the parents it returned;
        only parents missing from the response retry.
        """
        parents = [_association_identifier(parent, "requested parent ID") for parent in parent_ids]
        if len(set(parents)) != len(parents):
            raise RuntimeError("Duplicate HubSpot association requested parent ID")
        targets = {parent: set() for parent in parents}
        url = (
            f"{self.base_url}/crm/v4/associations/"
            f"{from_type}/{to_type}/batch/read"
        )
        for start in range(0, len(parents), ASSOCIATION_BATCH_READ_SIZE):
            self._read_chunk(
                (url, from_type, to_type, with_types),
                parents[start : start + ASSOCIATION_BATCH_READ_SIZE],
                targets,
            )
        return self._finished(targets, with_types)

    def _read_chunk(self, request, chunk, targets) -> None:
        """Drain one batch-read chunk, committing each parent's pages into ``targets``."""
        url, from_type, to_type, with_types = request
        pending = dict.fromkeys(chunk)
        state = {
            "retries": dict.fromkeys(pending, 0),
            "pages": dict.fromkeys(pending, 0),
            "seen": {parent: set() for parent in pending},
        }
        while pending:
            inputs = [
                {"id": parent, **({"after": cursor} if cursor is not None else {})}
                for parent, cursor in pending.items()
            ]
            data = self._post(
                "associations", url, {"inputs": inputs}, ASSOCIATION_MIN_INTERVAL_S
            )
            results = self._validate_results(data, pending, with_types=with_types)
            empty, has_errors = self._batch_errors(data)
            unresolved = []
            for parent in list(pending):
                if parent in empty and parent not in results and not has_errors:
                    # HubSpot answers a parent with no links explicitly, so
                    # this is a result rather than a failure: record the
                    # empty set and move on instead of retrying and then
                    # asking for each parent again individually.
                    del pending[parent]
                    continue
                # A returned parent page is valid on its own: HubSpot
                # answered it. Keep it even when the same batch carries
                # errors, and retry only the parents that are missing.
                if data.get("status") == "COMPLETE" and parent in results:
                    self._advance_parent(parent, results[parent], pending, state, targets)
                    continue
                if state["retries"][parent] < ASSOCIATION_MAX_RETRIES:
                    state["retries"][parent] += 1
                    unresolved.append(state["retries"][parent])
                    continue
                if self._get is None or not self._can_reconcile_not_found(data):
                    raise self._exhausted(data, from_type, to_type, len(pending), len(results))
                # GET and batch cursors are not interchangeable. Complete
                # fresh reads before replacing any old pages.
                targets.update({
                    item: self._read_one(from_type, to_type, item, with_types=with_types)
                    for item in pending
                })
                pending.clear()
                break
            if unresolved:
                self._sleep(min(2.0 ** (max(unresolved) - 1), ASSOCIATION_MAX_BACKOFF_S))

    def _batch_errors(self, data) -> tuple[set, bool]:
        """Return ``(empty parents, has unexplained errors)`` for one batch."""
        errors = data.get("errors", [])
        error_count = data.get("numErrors", 0)
        if (not isinstance(errors, list) or isinstance(error_count, bool)
                or not isinstance(error_count, int) or error_count < 0):
            raise RuntimeError("Malformed HubSpot association error envelope")
        # Validate every NO_ASSOCIATIONS_FOUND error whatever the batch
        # status, so a malformed one always fails closed with a wrapped
        # RuntimeError. Only a COMPLETE batch may resolve parents.
        empty = self._empty_association_parents(data)
        if data.get("status") != "COMPLETE":
            empty = set()
        # NO_ASSOCIATIONS_FOUND errors name their parent in
        # context.fromObjectId, so this one error kind is reliably
        # attributable to a parent HubSpot explicitly answered. A batch whose
        # errors are all explained carries no real failure; anything else
        # still sends the batch's parents through the retry branch.
        explained = [
            error for error in errors if self._explains_empty_parents(error, empty)
        ]
        return empty, len(errors) > len(explained) or error_count > len(explained)

    @staticmethod
    def _advance_parent(parent, result, pending, state, targets) -> None:
        found, cursor = result
        state["pages"][parent] += 1
        if state["pages"][parent] > ASSOCIATION_MAX_PAGES_PER_PARENT:
            raise RuntimeError("HubSpot association parent exceeded the page limit")
        if cursor is not None and cursor in state["seen"][parent]:
            raise RuntimeError("Repeated or cyclic HubSpot association cursor")
        targets[parent].update(found)
        if cursor is None:
            del pending[parent]
        else:
            state["seen"][parent].add(cursor)
            pending[parent] = cursor
            state["retries"][parent] = 0

    @staticmethod
    def _exhausted(data, from_type, to_type, requested, returned) -> RuntimeError:
        status = data.get("status")
        if not isinstance(status, str) or status not in {
            "COMPLETE", "PENDING", "PROCESSING", "CANCELED"
        }:
            status = "MISSING" if status is None else "UNKNOWN"
        errors = data.get("errors", [])
        error_count = len(errors) if isinstance(errors, list) else "malformed"
        categories, codes = _association_error_labels(errors)
        return RuntimeError(
            "Incomplete HubSpot associations: exhausted retries "
            f"(from_type={from_type}, to_type={to_type}, "
            f"status={status}, requested={requested}, "
            f"returned={returned}, errors={error_count}, "
            f"numErrors={data.get('numErrors', 0)}, "
            f"error_categories={categories}, error_codes={codes})"
        )

    @staticmethod
    def _finished(targets, with_types) -> dict[str, list]:
        if not with_types:
            return {
                parent: sorted(ids, key=_association_id_order)
                for parent, ids in targets.items()
            }

        def edge(item):
            object_id, type_id, category, label = item
            return {
                "id": object_id,
                "typeId": type_id,
                "category": category,
                "label": label,
            }

        return {
            parent: sorted(
                (edge(item) for item in found),
                key=lambda item: (
                    _association_id_order(item["id"]),
                    -1 if item["typeId"] is None else item["typeId"],
                    item["category"] or "",
                    item["label"] or "",
                ),
            )
            for parent, found in targets.items()
        }

    @staticmethod
    def _empty_association_parents(data: dict) -> set:
        """Parents HubSpot explicitly reported as having no associations.

        A parent with no links is not a missing parent: the batch read returns
        ``status: COMPLETE`` with an ``OBJECT_NOT_FOUND`` error whose
        ``subCategory`` is ``crm.associations.NO_ASSOCIATIONS_FOUND`` and whose
        ``context.fromObjectId`` names that parent. Trusting that answer avoids
        five retries plus two per-parent requests for every association-less
        record, which otherwise dominates a large snapshot.

        Only the explicit sub-category is trusted. Any other OBJECT_NOT_FOUND
        (for example a parent that genuinely does not exist) still retries and
        may still fall back to a per-parent read.

        Every NO_ASSOCIATIONS_FOUND error is validated, whatever its category
        or the batch status, so a malformed context always raises a wrapped
        RuntimeError instead of reaching code that would hash its values.
        """
        empty = set()
        errors = data.get("errors")
        if not isinstance(errors, list):
            return empty
        for error in errors:
            if not isinstance(error, dict):
                continue
            if "NO_ASSOCIATIONS_FOUND" not in str(error.get("subCategory") or ""):
                continue
            context = error.get("context")
            if not isinstance(context, dict):
                raise RuntimeError(
                    "Malformed HubSpot NO_ASSOCIATIONS_FOUND error context"
                )
            parents = context.get("fromObjectId")
            if not isinstance(parents, list):
                raise RuntimeError(
                    "Malformed HubSpot NO_ASSOCIATIONS_FOUND parent IDs"
                )
            for parent in parents:
                if not isinstance(parent, str) or not parent:
                    raise RuntimeError(
                        "Malformed HubSpot NO_ASSOCIATIONS_FOUND parent IDs"
                    )
                if error.get("category") == "OBJECT_NOT_FOUND":
                    empty.add(parent)
        return empty

    @staticmethod
    def _explains_empty_parents(error, empty: set) -> bool:
        """Whether an error only names parents already proven empty.

        Never hashes payload values: ``empty`` holds validated strings, so a
        non-string entry is simply unexplained and keeps the batch retrying.
        """
        if not isinstance(error, dict) or error.get("category") != "OBJECT_NOT_FOUND":
            return False
        if "NO_ASSOCIATIONS_FOUND" not in str(error.get("subCategory") or ""):
            return False
        context = error.get("context")
        parents = context.get("fromObjectId") if isinstance(context, dict) else None
        return isinstance(parents, list) and all(
            isinstance(parent, str) and parent in empty for parent in parents
        )

    @staticmethod
    def _can_reconcile_not_found(data: dict) -> bool:
        errors = data.get("errors")
        count = data.get("numErrors")
        return (
            data.get("status") == "COMPLETE"
            and isinstance(data.get("results"), list)
            and isinstance(errors, list) and bool(errors)
            and isinstance(count, int) and not isinstance(count, bool)
            and count == len(errors)
            and all(isinstance(error, dict) and error.get("category") == "OBJECT_NOT_FOUND"
                    for error in errors)
        )

    def _read_one(
        self, from_type: str, to_type: str, parent: str, *, with_types: bool = False
    ) -> set:
        encoded_from = quote(from_type, safe="")
        encoded_parent = quote(parent, safe="")
        base = f"{self.base_url}/crm/v3/objects/{encoded_from}/{encoded_parent}"
        url = (
            f"{self.base_url}/crm/v4/objects/{encoded_from}/{encoded_parent}"
            f"/associations/{quote(to_type, safe='')}"
        )
        targets, seen = set(), set()
        cursor = None
        pages = 0
        while True:
            params = {"limit": 500, **({"after": cursor} if cursor is not None else {})}
            data = self._get("associations", url, params, ASSOCIATION_MIN_INTERVAL_S)
            if data is None:
                if not self._parent_is_live(base, parent):
                    return set()
                raise RuntimeError("HubSpot association GET failed for an existing parent")
            pages += 1
            if pages > ASSOCIATION_MAX_PAGES_PER_PARENT:
                raise RuntimeError("HubSpot association parent exceeded the page limit")
            if (not isinstance(data, dict) or not isinstance(data.get("results"), list)
                    or any(key in data for key in ("errors", "numErrors", "category"))
                    or data.get("status", "COMPLETE") != "COMPLETE"):
                raise RuntimeError("Malformed HubSpot association GET collection")
            for result in data["results"]:
                if not isinstance(result, dict):
                    raise RuntimeError("Malformed HubSpot association GET target")
                object_id = _association_identifier(
                    result.get("toObjectId"), "GET target ID"
                )
                kinds = result.get("associationTypes")
                if not isinstance(kinds, list):
                    raise RuntimeError("Malformed HubSpot association GET target")
                if with_types:
                    if not kinds:
                        targets.add((object_id, None, None, None))
                    for kind in kinds:
                        type_id, category, label = _association_edge(kind)
                        targets.add((object_id, type_id, category, label))
                else:
                    targets.add(object_id)
            cursor = _association_next_cursor(data)
            if cursor is None:
                break
            if cursor in seen:
                raise RuntimeError("Repeated or cyclic HubSpot association GET cursor")
            seen.add(cursor)
        if not targets:
            # An empty collection cannot establish that the parent still exists.
            if not self._parent_is_live(base, parent):
                return set()
        return targets

    def _parent_is_live(self, base: str, parent: str) -> bool:
        obj = self._get(
            "associations",
            base,
            {"properties": "hs_object_id", "archived": "false"},
            ASSOCIATION_MIN_INTERVAL_S,
        )
        if obj is None:
            return False
        if (not isinstance(obj, dict) or obj.get("archived") is not False
                or any(key in obj for key in ("errors", "numErrors", "category"))
                or obj.get("status", "COMPLETE") != "COMPLETE"
                or _association_identifier(obj.get("id"), "GET parent ID") != parent):
            raise RuntimeError("Unproven HubSpot association GET parent identity")
        return True

    @staticmethod
    def _validate_results(data, pending: dict, *, with_types: bool = False) -> dict:
        if not isinstance(data, dict):
            raise RuntimeError("Malformed HubSpot association batch")
        results = data.get("results", [])
        if not isinstance(results, list):
            raise RuntimeError("Malformed HubSpot association results")
        parsed = {}
        for result in results:
            if not isinstance(result, dict) or not isinstance(result.get("from"), dict):
                raise RuntimeError("Malformed HubSpot association parent")
            parent = _association_identifier(result["from"].get("id"), "parent ID")
            if parent not in pending or parent in parsed:
                raise RuntimeError("Unrequested or duplicate HubSpot association parent")
            if not isinstance(result.get("to"), list):
                raise RuntimeError("Malformed HubSpot association target list")
            found = set()
            for target in result["to"]:
                if not isinstance(target, dict):
                    raise RuntimeError("Malformed HubSpot association target")
                object_id = _association_identifier(
                    target.get("toObjectId"), "target ID"
                )
                validated = []
                if with_types:
                    kinds = target.get("associationTypes")
                    if kinds is not None and not isinstance(kinds, list):
                        raise RuntimeError("Malformed HubSpot association type")
                    validated = [_association_edge(kind) for kind in (kinds or [])]
                if with_types:
                    if not validated:
                        found.add((object_id, None, None, None))
                    for type_id, category, label in validated:
                        found.add((object_id, type_id, category, label))
                else:
                    found.add(object_id)
            parsed[parent] = (found, _association_next_cursor(result))
        return parsed

"""Checkpoint complete CM360 report groups without shortening native reach periods."""

import hashlib
import json
import logging
import math
import time
from contextlib import contextmanager

from databricks.labs.community_connector.interface import SupportsPartitionedStream


PERIOD_STREAM_TABLE = "reach_report_period_incremental"
_MAX_MANIFEST_BYTES = 1024 * 1024
_QUERY_GROUPS = 10      # groups one query (pipeline update) may plan
_QUERY_SECONDS = 1800   # no new group is planned after this long in one query
_GROUP_SECONDS = 1800   # each group's own export budget, from get_partitions
_KEYS = ("profile_id", "delivery_country", "advertiser_id", "campaign_id")
# Per campaign the manifest keeps its key, its period bounds and status, and the four
# fields a row without a reach report still outputs. Values shared by every row
# (account, metadata file time, cutoff) are stored once in the manifest.
_MANIFEST_FIELDS = (*_KEYS, "period_start", "period_end", "coverage_status",
                    "advertiser_name", "campaign_name", "campaign_start_date", "campaign_end_date")
_OFFSET_VERSION = 2
logger = logging.getLogger(__name__)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _key(row):
    values = tuple(row[name] for name in _KEYS)
    if not all(isinstance(value, str) and value for value in values):
        raise ValueError("CM360 period metadata has an invalid campaign key")
    return values


def _groups(rows):
    groups = {}
    for index, row in enumerate(rows):
        bounds = ((row["period_start"], row["period_end"])
                  if row["coverage_status"] == "COMPLETE" else ("", ""))
        groups.setdefault(bounds, []).append(index)
    return [groups[bounds] for bounds in sorted(groups)]


class PeriodReachStreamMixin(SupportsPartitionedStream):
    """Source-only mixin; the Spark offset is the sole durable progress store."""

    # Provided by GoogleCm360LakeflowConnect, which overrides every stub below.
    _profile_id: str

    @property
    def _client(self):
        """The host's Cm360Client; `_period_bounded` sets its deadline."""
        raise NotImplementedError

    def _period_stream_options(self, table_options):
        """Return validated ReadOptions for the incremental period table."""
        raise NotImplementedError

    def _period_stream_discover(self, options, previous=None):
        """Return (rows, profile_row, country_id): one cutoff's campaign membership."""
        raise NotImplementedError

    def _period_stream_export(self, campaigns, options, manifest):
        """Export native reach for one frozen group; return one row per campaign."""
        raise NotImplementedError

    def _sweep_stale_reports(self, telemetry=None):
        """Best effort: delete this connector's temporary reports older than a day."""
        raise NotImplementedError

    def is_partitioned(self, table_name):
        return table_name == PERIOD_STREAM_TABLE

    def _period_identity(self, options):
        return {
            "profile_id": self._profile_id,
            "metadata_anchor": options.sync_start_date.isoformat(),
            "reporting_timezone": str(options.reporting_timezone),
            "advertiser_ids": sorted(set(options.advertiser_ids)),
            "delivery_country_codes": list(options.delivery_country_codes),
        }

    def _period_budget(self):
        if not hasattr(self, "_period_query_deadline"):
            self._period_query_deadline = time.time() + _QUERY_SECONDS
        return self._period_query_deadline

    @contextmanager
    def _period_bounded(self, deadline_epoch):
        remaining = deadline_epoch - time.time()
        if remaining <= 0:
            raise TimeoutError("CM360 period query execution deadline reached")
        with self._client.deadline(remaining) as deadline:
            yield
            if time.monotonic() >= deadline:
                raise TimeoutError("CM360 period query execution deadline reached")

    @staticmethod
    def _period_offset(manifest, position):
        text = _json(manifest)
        if len(text.encode()) > _MAX_MANIFEST_BYTES:
            raise ValueError("CM360 period checkpoint manifest exceeds 1MiB")
        return {"version": _OFFSET_VERSION, "manifest": text, "position": position,
                "manifest_sha256": hashlib.sha256(text.encode()).hexdigest()}

    def _identity_changes(self, manifest, options):
        """Names of scope options that differ between a checkpoint and the current options."""
        stored, current = manifest["identity"], self._period_identity(options)
        if not isinstance(stored, dict):
            raise ValueError("CM360 period checkpoint manifest is invalid")
        return sorted(name for name, value in current.items() if stored.get(name) != value)

    @staticmethod
    def _scope_changed_error(cutoff, changes):
        return ValueError(
            f"CM360 period options changed before cutoff {cutoff} finished: "
            f"{', '.join(changes)}. Restore the earlier values until the cutoff finishes; "
            "change them afterwards together with a later sync_end_date, or set "
            "abandon_unfinished_cutoff=true with a later sync_end_date to drop the cutoff"
        )

    def _period_state(self, offset, options, *, check_identity=True):
        if not isinstance(offset, dict) or set(offset) != {
            "version", "manifest", "position", "manifest_sha256",
        }:
            raise ValueError("CM360 period checkpoint shape is invalid")
        text = offset["manifest"]
        if (not isinstance(offset["version"], int) or isinstance(offset["version"], bool)
                or offset["version"] != _OFFSET_VERSION
                or not isinstance(text, str)):
            raise ValueError("CM360 period checkpoint manifest is corrupt or unsupported")
        if (len(text.encode()) > _MAX_MANIFEST_BYTES
                or hashlib.sha256(text.encode()).hexdigest() != offset["manifest_sha256"]):
            raise ValueError("CM360 period checkpoint manifest is corrupt or unsupported")
        try:
            manifest = json.loads(text)
            groups = _groups(manifest["rows"])
            changes = self._identity_changes(manifest, options)
            valid = isinstance(manifest["cutoff"], str) and bool(manifest["rows"])
        except (ValueError, TypeError, KeyError) as error:
            raise ValueError("CM360 period checkpoint manifest is invalid") from error
        position = offset["position"]
        if (not valid or not isinstance(position, int) or isinstance(position, bool)
                or not 0 <= position <= len(groups)):
            raise ValueError("CM360 period checkpoint position is invalid")
        if check_identity and changes:
            raise self._scope_changed_error(manifest["cutoff"], changes)
        return manifest, groups

    def _plan_next_group(self, start, total):
        """Plan exactly one more group, unless this query's group cap or budget is spent."""
        if getattr(self, "_period_planned_start", None) == start:
            return dict(self._period_planned_end)
        planned = getattr(self, "_period_groups_planned", 0)
        reason = ("group_cap" if planned >= _QUERY_GROUPS
                  else "query_budget" if time.time() >= self._period_budget() else None)
        if reason is not None:
            if not getattr(self, "_period_pause_logged", False):
                logger.info(
                    "CM360 incremental planning paused reason=%s position=%d total=%d; "
                    "the next triggered pipeline update continues",
                    reason, start["position"], total,
                )
                self._period_pause_logged = True
            return start
        end = {**start, "position": start["position"] + 1}
        self._period_groups_planned = planned + 1
        self._period_planned_start, self._period_planned_end = dict(start), dict(end)
        return end

    def latest_offset(self, table_name, table_options, start_offset=None):
        if not self.is_partitioned(table_name):
            raise NotImplementedError("Only incremental period reach is partitioned")
        options = self._period_stream_options(table_options)
        if start_offset is not None and not isinstance(start_offset, dict):
            raise ValueError("CM360 period checkpoint must be a dictionary")
        # Driver side, once per reader: clear reports a killed task left behind.
        self._sweep_stale_reports()
        start = start_offset if start_offset is not None else {}
        cutoff = options.sync_end_date.isoformat()
        identity = _json({**self._period_identity(options), "cutoff": cutoff})
        if getattr(self, "_period_query_identity", identity) != identity:
            raise ValueError("CM360 period configuration changed within a query")
        self._period_query_identity = identity
        previous = abandoned = None
        if start:
            manifest, groups = self._period_state(start, options, check_identity=False)
            changes = self._identity_changes(manifest, options)
            if start["position"] < len(groups):
                if not (options.abandon_unfinished_cutoff and manifest["cutoff"] < cutoff):
                    if changes:
                        raise self._scope_changed_error(manifest["cutoff"], changes)
                    if manifest["cutoff"] != cutoff:
                        raise ValueError(
                            f"CM360 period cutoff {manifest['cutoff']} is unfinished "
                            f"({start['position']} of {len(groups)} groups); keep "
                            f"sync_end_date={manifest['cutoff']} until it finishes, or set "
                            "abandon_unfinished_cutoff=true together with a later "
                            "sync_end_date to drop it"
                        )
                    return self._plan_next_group(start, len(groups))
                # Opt-in: drop the unfinished cutoff and start the later one. `previous`
                # stays None, so no NOT_REFRESHED row can point at the partial cutoff.
                abandoned = (manifest["cutoff"], start["position"], len(groups))
            elif manifest["cutoff"] == cutoff:
                if changes:
                    raise ValueError(
                        f"CM360 period cutoff {cutoff} already finished with different "
                        f"{', '.join(changes)}. Set a later sync_end_date to load with "
                        "the new values"
                    )
                return start
            elif manifest["cutoff"] > cutoff:
                raise ValueError(
                    f"CM360 period sync_end_date={cutoff} is earlier than the finished "
                    f"cutoff {manifest['cutoff']}"
                )
            else:
                # A changed scope must not reuse the old cohort's refresh decisions.
                previous = None if changes else manifest
        if not hasattr(self, "_period_discovery"):
            if abandoned is not None:
                logger.warning(
                    "CM360 period abandoned unfinished cutoff %s after %d of %d groups; "
                    "starting cutoff %s. Rows already loaded for the abandoned cutoff stay "
                    "in the table", *abandoned, cutoff,
                )
            with self._period_bounded(self._period_budget()):
                rows, profile, country_id = self._period_stream_discover(options, previous)
            if not rows:
                raise ValueError("CM360 period metadata discovery is empty")
            rows = sorted(rows, key=_key)
            if len({_key(row) for row in rows}) != len(rows):
                raise ValueError("CM360 period metadata returned duplicate campaigns")
            self._period_discovery = self._period_offset({
                "identity": self._period_identity(options), "cutoff": cutoff,
                "rows": [{name: row[name] for name in _MANIFEST_FIELDS} for row in rows],
                # One metadata export: every row carries the same file time.
                "file_last_modified_at": rows[0]["report_file_last_modified_at"],
                "profile": profile, "country_id": country_id,
            }, 0)
        return dict(self._period_discovery)

    def get_partitions(self, table_name, table_options, start_offset=None, end_offset=None):
        if not self.is_partitioned(table_name):
            raise NotImplementedError("Preserve existing batch-reader fallback")
        options = self._period_stream_options(table_options)
        manifest, _ = self._period_state(end_offset, options)
        if manifest["cutoff"] != options.sync_end_date.isoformat():
            raise ValueError("CM360 period partition cutoff differs from configured cutoff")
        first = 0
        if start_offset:
            if not isinstance(start_offset, dict):
                raise ValueError("CM360 period interval start is invalid")
            same_cohort = start_offset.get("manifest") == end_offset["manifest"]
            previous, groups = self._period_state(
                start_offset, options, check_identity=same_cohort)
            if same_cohort:
                first = start_offset["position"]
            elif (previous["cutoff"] >= manifest["cutoff"]
                  or (start_offset["position"] != len(groups)
                      and not options.abandon_unfinished_cutoff)):
                raise ValueError("CM360 period interval changed unfinished campaign membership")
        elif start_offset not in (None, {}):
            raise ValueError("CM360 period interval start is invalid")
        last = end_offset["position"]
        if first > last:
            raise ValueError("CM360 period interval is reversed")
        if first == last:
            return []
        if last - first > _QUERY_GROUPS:
            raise ValueError(
                f"CM360 period interval holds {last - first} groups, more than {_QUERY_GROUPS}")
        # Each range gets its own budget from now, independent of planning time.
        return [{"offset": end_offset, "first": first,
                 "deadline_epoch": time.time() + _GROUP_SECONDS * (last - first)}]

    def read_partition(self, table_name, partition, table_options):
        if not self.is_partitioned(table_name):
            raise NotImplementedError("Only incremental period reach is partitioned")
        options = self._period_stream_options(table_options)
        manifest, groups = self._period_state(partition["offset"], options)
        first, last = partition["first"], partition["offset"]["position"]
        if (manifest["cutoff"] != options.sync_end_date.isoformat()
                or not isinstance(first, int) or isinstance(first, bool) or not 0 <= first <= last):
            raise ValueError("CM360 period partition boundaries or deadline are invalid")
        if (not isinstance(partition["deadline_epoch"], (int, float))
                or not math.isfinite(partition["deadline_epoch"])):
            raise ValueError("CM360 period partition boundaries or deadline are invalid")
        rows = []
        self._period_checked_shapes = set()  # compatible-fields checks done in this read
        with self._period_bounded(partition["deadline_epoch"]):
            for position in range(first, last):
                frozen = [manifest["rows"][index] for index in groups[position]]
                started = time.monotonic()
                try:
                    values = self._period_stream_export(frozen, options, manifest)
                except Exception as error:
                    context = (
                        f"CM360 incremental group failed position={position + 1} "
                        f"total={len(groups)} interval_first={first} interval_last={last} "
                        f"elapsed_seconds={time.monotonic() - started:.3f}"
                    )
                    logger.warning("%s", context)
                    if hasattr(error, "add_note"):
                        error.add_note(context)
                    raise
                if (len(values) != len(frozen)
                        or {_key(value) for value in values} != {_key(row) for row in frozen}
                        or any(value["source_cutoff_date"] != manifest["cutoff"]
                               for value in values)):
                    raise ValueError("CM360 period interval returned unexpected campaign rows")
                rows.extend({**value, "snapshot_campaign_count": len(manifest["rows"])}
                            for value in values)
                logger.info("CM360 incremental group completed position=%d total=%d",
                            position + 1, len(groups))
        # Nothing is yielded until the entire requested interval has succeeded.
        return iter(rows)

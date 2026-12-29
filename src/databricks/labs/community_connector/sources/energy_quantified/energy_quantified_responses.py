"""Response normalisation for the Energy Quantified connector.

Turns Energy Quantified JSON responses into flat rows that match
``energy_quantified_schemas.TABLE_SCHEMAS``: hoists primary-key fields
to top-level columns, flattens the ``resolution`` block, and keeps only
the declared fields so new API fields cannot change the schema.
"""

from typing import Any

# pylint: disable-next=line-too-long
from databricks.labs.community_connector.sources.energy_quantified.energy_quantified_schemas import (
    EMBEDDED_CURVE_STRUCT,
)

EMBEDDED_CURVE_FIELDS: tuple[str, ...] = tuple(EMBEDDED_CURVE_STRUCT.fieldNames())


def normalise_curve(raw: dict[str, Any]) -> dict[str, Any]:
    """Return a curve record with only the schema's declared fields.

    Drops any keys the API may add in future versions so the schema
    stays stable.  ``place`` is preserved as-is; the embedded struct
    schema tolerates missing keys.

    EQ nests ``frequency`` and ``timezone`` inside a ``resolution`` block
    on the wire (``{"resolution": {"frequency": "PT1H", "timezone":
    "CET"}}``).  We flatten them to top-level columns so the schema
    can express them as plain fields and downstream consumers don't
    have to walk a struct for them.  Both the live API and the
    simulator corpus always send the ``resolution`` block.
    """
    if not isinstance(raw, dict):
        return {}
    resolution = raw.get("resolution") if isinstance(raw.get("resolution"), dict) else {}
    out: dict[str, Any] = {
        "name": raw.get("name"),
        "curve_type": raw.get("curve_type"),
        "data_type": raw.get("data_type"),
        "area": raw.get("area"),
        "area_sink": raw.get("area_sink"),
        "area_source": raw.get("area_source"),
        "place": _slim_place(raw.get("place")),
        "frequency": resolution.get("frequency"),
        "timezone": resolution.get("timezone"),
        "categories": raw.get("categories"),
        "unit": raw.get("unit"),
        "denominator": raw.get("denominator"),
        "source": raw.get("source"),
        "commodity": raw.get("commodity"),
        "subscription": _slim_subscription(raw.get("subscription")),
        "description": _slim_description(raw.get("description")),
    }
    return out


def _slim_place(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    return {
        "type": value.get("type"),
        "key": value.get("key"),
        "name": value.get("name"),
        "unit": value.get("unit"),
        "fuels": value.get("fuels"),
        "areas": value.get("areas"),
    }


def _slim_subscription(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    return {"access": value.get("access"), "type": value.get("type")}


def _slim_description(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    return {"source": value.get("source"), "notes": value.get("notes")}


def embedded_curve(raw: dict[str, Any]) -> dict[str, Any]:
    """Slim down the embedded curve metadata to the declared struct fields.

    The embedded curve sub-object on /timeseries / /instances / /periods
    / /ohlc / /srmc responses has the same shape as a catalog curve, so
    this reuses :func:`normalise_curve` and keeps the
    ``EMBEDDED_CURVE_STRUCT`` fields.
    """
    if not isinstance(raw, dict):
        return {}
    curve = normalise_curve(raw)
    return {field: curve[field] for field in EMBEDDED_CURVE_FIELDS}


def _data_list(body: Any, label: str) -> list:
    """The ``data`` list of a range response; raise on any other shape.

    A body that is not a JSON object, or has no ``data`` list, would
    otherwise read as zero rows while the cursor moves past the window
    (``ohlc`` / ``srmc`` never re-read it), so the sync stops instead.
    An empty list is a real empty window and is returned as is.
    """
    if not isinstance(body, dict):
        raise RuntimeError(
            f"Energy Quantified {label} response is not a JSON object "
            f"({type(body).__name__}); not reading it as an empty window"
        )
    data = body.get("data")
    if not isinstance(data, list):
        raise RuntimeError(
            f"Energy Quantified {label} response has no 'data' list; "
            "not reading it as an empty window"
        )
    return data


def _object_items(data: list, label: str) -> list[dict]:
    """``data`` when every item is a JSON object; raise naming ``label`` otherwise.

    A skipped item would be lost: the cursor (or an instance's tag mark)
    still moves past the window, and ``ohlc`` / ``srmc`` never re-read it.
    """
    for item in data:
        if not isinstance(item, dict):
            raise RuntimeError(
                f"Energy Quantified {label} response has a data item that is not "
                f"a JSON object ({type(item).__name__}); not skipping it"
            )
    return data


def explode_timeseries_response(curve_name: str, body: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten ``/timeseries/{curve}/`` response into one row per data point."""
    data = _object_items(_data_list(body, "timeseries"), "timeseries")
    resolution = body.get("resolution") or {}
    unit = body.get("unit")
    denominator = body.get("denominator")
    curve = body.get("curve") or {}
    embedded = embedded_curve(curve)
    rows: list[dict[str, Any]] = []
    for item in data:
        rows.append(
            {
                "curve_name": curve.get("name") or curve_name,
                "datetime": item.get("d"),
                "value": item.get("v"),
                "scenarios": item.get("s"),
                "unit": unit,
                "denominator": denominator,
                "frequency": resolution.get("frequency"),
                "timezone": resolution.get("timezone"),
                "curve": embedded,
            }
        )
    return rows


def explode_instance_response(curve_name: str, body: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten one instance object (full-load form) into per-delivery rows.

    An instance without a ``data`` list raises naming the curve: read as
    zero rows, its tag mark would still move past it, so that forecast
    would never be fetched again.  An empty list is a real empty instance.
    """
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, list):
        raise RuntimeError(
            f"Energy Quantified instances returned an instance of curve {curve_name!r} "
            "without a data list; not reading it as an empty instance"
        )
    _object_items(data, f"instances (curve {curve_name!r})")
    resolution = body.get("resolution") or {}
    unit = body.get("unit")
    denominator = body.get("denominator")
    curve = body.get("curve") or {}
    embedded = embedded_curve(curve)
    instance = body.get("instance") or {}
    issued = instance.get("issued")
    tag = instance.get("tag") or ""
    rows: list[dict[str, Any]] = []
    for item in data:
        rows.append(
            {
                "curve_name": curve.get("name") or curve_name,
                "issued": issued,
                "tag": tag,
                "datetime": item.get("d"),
                "value": item.get("v"),
                "unit": unit,
                "denominator": denominator,
                "frequency": resolution.get("frequency"),
                "timezone": resolution.get("timezone"),
                "curve": embedded,
            }
        )
    return rows


def explode_periods_response(curve_name: str, body: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten ``/periods/{curve}/`` response into one row per period."""
    data = _object_items(_data_list(body, "periods"), "periods")
    resolution = body.get("resolution") or {}
    unit = body.get("unit")
    denominator = body.get("denominator")
    curve = body.get("curve") or {}
    embedded = embedded_curve(curve)
    rows: list[dict[str, Any]] = []
    for item in data:
        rows.append(
            {
                "curve_name": curve.get("name") or curve_name,
                "begin": item.get("begin"),
                "end": item.get("end"),
                "value": item.get("v"),
                "capacity": item.get("capacity"),
                "unit": unit,
                "denominator": denominator,
                "timezone": resolution.get("timezone"),
                "curve": embedded,
            }
        )
    return rows


def explode_ohlc_response(curve_name: str, body: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten ``/ohlc/{curve}/`` response.

    Hoists every ``product.*`` field to top-level so the framework
    can use them in the composite primary key.
    """
    data = _object_items(_data_list(body, "ohlc"), "ohlc")
    unit = body.get("unit")
    denominator = body.get("denominator")
    curve = body.get("curve") or {}
    embedded = embedded_curve(curve)
    rows: list[dict[str, Any]] = []
    for item in data:
        product = item.get("product") or {}
        missing = [k for k in ("delivery", "front") if product.get(k) in (None, "")]
        if missing:
            # Both are part of the key, and the framework drops a row whose
            # key has a null, so stop rather than lose it.
            raise RuntimeError(
                f"Energy Quantified ohlc returned a product without {missing} for {curve_name}"
            )
        rows.append(
            {
                "curve_name": curve.get("name") or curve_name,
                "traded_at": product.get("traded_at"),
                "period": product.get("period") or "",
                "front": product.get("front"),
                "delivery": product.get("delivery"),
                "open": item.get("open"),
                "high": item.get("high"),
                "low": item.get("low"),
                "close": item.get("close"),
                "settlement": item.get("settlement"),
                "volume": item.get("volume"),
                "open_interest": item.get("open_interest"),
                "unit": unit,
                "denominator": denominator,
                "curve": embedded,
            }
        )
    return rows


def explode_srmc_response(
    curve_name: str,
    body: dict[str, Any],
    table_options: dict[str, str],
) -> list[dict[str, Any]]:
    """Flatten the SRMC timeseries response.

    EQ wraps the actual data points inside a nested ``timeseries``
    sub-envelope: ``{curve, unit, denominator, contract, srmc_options,
    timeseries: {curve, contract, resolution, unit, denominator,
    data: [{d, v}]}}``.  The sub-envelope is the source of truth for
    ``resolution`` / ``data``; the outer envelope carries the SRMC-
    specific ``srmc_options`` (which the API spells differently from
    the in-block ``options`` field used by other endpoints).

    Stamps the contract period / front / delivery from the response
    ``contract`` block (falling back to ``table_options`` if absent)
    so each row carries its full composite PK.
    """
    if not isinstance(body, dict):
        _data_list(body, "srmc")  # raises: not a JSON object
    inner = body.get("timeseries") if isinstance(body.get("timeseries"), dict) else {}
    # Some simulator corpora pre-flatten the response — fall back to
    # the outer envelope for ``data`` / ``resolution`` when the nested
    # ``timeseries`` block is absent.
    data_items = _object_items(
        _data_list(inner if isinstance(inner.get("data"), list) else body, "srmc"), "srmc"
    )
    resolution = (inner.get("resolution") if inner else None) or body.get("resolution") or {}
    unit = (inner.get("unit") if inner else None) or body.get("unit")
    denominator = (inner.get("denominator") if inner else None) or body.get("denominator")
    curve = (inner.get("curve") if inner else None) or body.get("curve") or {}
    embedded = embedded_curve(curve)
    contract = body.get("contract") or (inner.get("contract") if inner else None) or {}
    # EQ sends ``srmc_options`` at the top level.  The simulator can
    # only put extras at one nesting level, so its corpus carries them
    # in the inner ``timeseries`` block instead.
    options = (
        body.get("srmc_options") or (inner.get("srmc_options") if inner else None) or {}
    )

    period = contract.get("period") or table_options.get("period") or ""
    front = contract.get("front")
    if front is None and "front" in table_options:
        try:
            front = int(table_options["front"])
        except (TypeError, ValueError):
            front = None
    queried_delivery = (table_options.get("delivery") or "").strip()
    delivery = contract.get("delivery") or queried_delivery or None
    # The key follows how the contract was queried: a delivery query keeps
    # ``delivery:<date>`` even when the response also names a front, which
    # changes as the contract rolls.
    if queried_delivery:
        contract_key = _srmc_contract_key(None, delivery)
    else:
        contract_key = _srmc_contract_key(front, delivery)

    rows: list[dict[str, Any]] = []
    for item in data_items:
        rows.append(
            {
                "curve_name": curve.get("name") or curve_name,
                "date": item.get("d"),
                "value": item.get("v"),
                "period": period,
                "contract_key": contract_key,
                "front": front,
                "delivery": delivery,
                "efficiency": options.get("efficiency"),
                "carbon_emissions": options.get("carbon_emissions"),
                "unit": unit,
                "denominator": denominator,
                "frequency": resolution.get("frequency"),
                "timezone": resolution.get("timezone"),
                "options": _slim_srmc_options(options),
                "curve": embedded,
            }
        )
    return rows


def _srmc_contract_key(front: int | None, delivery: str | None) -> str:
    """Return the always-populated contract identifier used in the srmc PK.

    A request names its contract by ``front`` or by ``delivery``, so
    exactly one of the two is set on every row (``_fetch_srmc``
    rejects requests with neither).
    """
    if front is not None:
        return f"front:{front}"
    if delivery:
        return f"delivery:{delivery}"
    raise ValueError("SRMC response has neither a front nor a delivery contract")


def _slim_srmc_options(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    return {
        "efficiency": value.get("efficiency"),
        "carbon_emissions": value.get("carbon_emissions"),
        "api2_tonne_to_mwh": value.get("api2_tonne_to_mwh"),
        "gas_therm_to_mwh": value.get("gas_therm_to_mwh"),
        "carbon_tax_area": value.get("carbon_tax_area"),
    }

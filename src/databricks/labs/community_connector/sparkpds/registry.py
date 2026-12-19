"""
Registry helpers for Lakeflow source DataSources.

Connectors outside this package declare a ``lakeflow.connectors`` entry point;
:func:`find_data_source` and :func:`register` resolve them by name.

Three ways to register a source with Spark, all valid:

1. Direct import (preferred for wheel-installed connectors)::

       from databricks.labs.community_connector.sources.gmail import GmailDataSource
       spark.dataSource.register(GmailDataSource)
       df = spark.read.format("lakeflow_connect").option(...).load()

2. Lookup by source name (handy when the source is selected at runtime)::

       from databricks.labs.community_connector.sparkpds import find_data_source
       spark.dataSource.register(find_data_source("gmail"))

3. Legacy ``register()`` (used by pipeline templates)::

       from databricks.labs.community_connector import register
       register(spark, "gmail")

   This resolves a ``lakeflow.connectors`` entry point of that name, else the
   pre-merged single-file deployment (``_generated_<source>_python_source.py``),
   and registers the ``lakeflow_connect`` format. It will be deprecated — new
   code should call ``spark.dataSource.register`` with the source's
   ``DataSource`` class (path 1) or :func:`find_data_source` (path 2) instead.
"""

import importlib
import importlib.metadata
import importlib.util
import inspect
import logging
import sys
from types import ModuleType
from typing import Type

from pyspark.sql import SparkSession

from databricks.labs.community_connector.sparkpds.lakeflow_datasource import LakeflowSource


_BASE_PKG = "databricks.labs.community_connector.sources"

logger = logging.getLogger(__name__)

ENTRY_POINT_GROUP = "lakeflow.connectors"


def _in_tree_source_exists(source_name: str) -> bool:
    """Whether ``sources.<source_name>`` exists in-tree, without importing it."""
    try:
        return importlib.util.find_spec(f"{_BASE_PKG}.{source_name}") is not None
    except (ImportError, ValueError):
        return False


def _load_entry_point_source(source_name: str):
    """Return the ``LakeflowSource`` subclass registered under *source_name*, or ``None``."""
    matches = importlib.metadata.entry_points(group=ENTRY_POINT_GROUP, name=source_name)
    if not matches:
        return None
    if len({ep.value for ep in matches}) > 1:
        claimants = sorted(f"{ep.dist.name if ep.dist else '?'} ({ep.value})" for ep in matches)
        raise ValueError(
            f"Multiple '{ENTRY_POINT_GROUP}' entry points named '{source_name}': "
            f"{', '.join(claimants)}. Uninstall all but one."
        )
    entry_point = next(iter(matches))
    try:
        obj = entry_point.load()
    except Exception as exc:
        raise ValueError(
            f"Failed to load entry point '{source_name}' in group "
            f"'{ENTRY_POINT_GROUP}' ({entry_point.value}): {exc}"
        ) from exc
    if not (inspect.isclass(obj) and issubclass(obj, LakeflowSource) and obj is not LakeflowSource):
        raise ValueError(
            f"Entry point '{source_name}' in group '{ENTRY_POINT_GROUP}' "
            f"({entry_point.value}) must resolve to a LakeflowSource subclass, got {obj!r}."
        )
    if _in_tree_source_exists(source_name):
        logger.warning(
            "Entry point '%s' in group '%s' (%s, from distribution '%s') overrides the "
            "in-tree source package '%s.%s'.",
            source_name, ENTRY_POINT_GROUP, entry_point.value,
            entry_point.dist.name if entry_point.dist else "unknown", _BASE_PKG, source_name,
        )
    logger.info(
        "Resolved source '%s' from entry point %s (distribution '%s' %s).",
        source_name, entry_point.value,
        entry_point.dist.name if entry_point.dist else "unknown",
        entry_point.dist.version if entry_point.dist else "?",
    )
    _pickle_by_value(obj)
    return obj


# pkgutil-style namespaces have a ``__file__`` and look like regular packages, but
# pickling one by value would drag in everything under it, e.g. ``databricks.sdk``.
_SHARED_NAMESPACES = frozenset({"databricks", "databricks.labs"})

_FRAMEWORK_PKG = "databricks.labs.community_connector"

# Framework subpackages that Python workers need. ``sources`` is left out on purpose:
# cloudpickle matches parent packages, so registering the whole framework would pickle
# every in-tree source by value for the rest of the process.
_FRAMEWORK_WORKER_PACKAGES = (
    f"{_FRAMEWORK_PKG}.sparkpds",
    f"{_FRAMEWORK_PKG}.interface",
    f"{_FRAMEWORK_PKG}.libs",
)


def _regular_package_root(module_name: str) -> str:
    """Return the outermost ancestor of *module_name* that is not a namespace package."""
    parts = module_name.split(".")
    for end in range(1, len(parts) + 1):
        name = ".".join(parts[:end])
        if name in _SHARED_NAMESPACES:
            continue
        if getattr(sys.modules.get(name), "__file__", None):
            return name
    return module_name


def _pickle_by_value(source_cls: type) -> None:
    """Ship the connector and framework to Python workers by value.

    Workers that create the data source cannot always import installed wheels, so
    classes must travel inside the pickle, as the merged ``_generated`` module's do.
    Only the framework's worker-facing subpackages are registered, not ``sources``.
    """
    from pyspark import cloudpickle  # pylint: disable=import-outside-toplevel

    connector_root = _regular_package_root(source_cls.__module__)
    roots = list(_FRAMEWORK_WORKER_PACKAGES)
    # A connector inside the framework package is covered by the in-tree pickling path.
    if connector_root != _FRAMEWORK_PKG and not connector_root.startswith(_FRAMEWORK_PKG + "."):
        roots.insert(0, connector_root)
    for name in dict.fromkeys(roots):
        module = sys.modules.get(name)
        if module is not None:
            cloudpickle.register_pickle_by_value(module)


def find_data_source(source_name: str) -> Type[LakeflowSource]:
    """Return the ``<Source>DataSource`` class exposed by a source package.

    Looks in ``databricks.labs.community_connector.sources.<source_name>`` for
    a :class:`LakeflowSource` subclass and returns it. The match restricts to
    classes defined inside the source package so unrelated re-exports (e.g.
    the base ``LakeflowSource`` itself) don't satisfy the search.

    Entry points in the ``lakeflow.connectors`` group take precedence over the
    in-tree package lookup, with a warning when one overrides an in-tree source.
    Resolving an entry point also registers its package and the framework for
    pickling by value, which changes process-wide ``cloudpickle`` state.

    Raises:
        ValueError: when no entry point or source package matches, the package
            doesn't expose a :class:`LakeflowSource` subclass, or the entry
            point is ambiguous, fails to load, or isn't a :class:`LakeflowSource`
            subclass.
    """
    from_entry_point = _load_entry_point_source(source_name)
    if from_entry_point is not None:
        return from_entry_point

    package_fqn = f"{_BASE_PKG}.{source_name}"
    try:
        package = importlib.import_module(package_fqn)
    except ModuleNotFoundError as exc:
        raise ValueError(
            f"Source '{source_name}' not found. "
            f"Make sure the package '{package_fqn}' is installed or a "
            f"'{ENTRY_POINT_GROUP}' entry point named '{source_name}' is declared."
        ) from exc

    for _, obj in inspect.getmembers(package, inspect.isclass):
        module = getattr(obj, "__module__", "")
        # Match on the package boundary, not a bare prefix, so a source whose
        # name is a prefix of another (e.g. "github" vs "github_enterprise")
        # can't resolve to the wrong package's class.
        in_package = module == package_fqn or module.startswith(package_fqn + ".")
        if issubclass(obj, LakeflowSource) and obj is not LakeflowSource and in_package:
            return obj

    raise ValueError(
        f"Could not find a LakeflowSource subclass for source '{source_name}'. "
        f"Expose a ``<Source>DataSource`` class from '{package_fqn}.__init__' "
        f"that sets '_lakeflow_connect_cls'."
    )


def _get_source_module(source_name: str, module_name: str) -> ModuleType:
    """Import a module from a source package."""
    try:
        importlib.import_module(f"{_BASE_PKG}.{source_name}")
    except ModuleNotFoundError as exc:
        raise ValueError(
            f"Source '{source_name}' not found. "
            f"Make sure the directory 'src/databricks/labs/community_connector/sources/{source_name}/' exists."
        ) from exc

    module_path = f"{_BASE_PKG}.{source_name}.{module_name}"
    return importlib.import_module(module_path)  # raises ModuleNotFoundError if absent


def _get_register_function(source_name: str):
    """Return ``register_lakeflow_source`` from the pre-merged source module.

    Raises ``ModuleNotFoundError`` when the source has no merged file, or
    ``AttributeError`` when the module lacks the function, so the caller can
    fall back to the per-source DataSource class lookup.
    """
    module_name = f"_generated_{source_name}_python_source"
    module = _get_source_module(source_name, module_name)

    if not hasattr(module, "register_lakeflow_source"):
        raise AttributeError(
            f"Module '{module_name}' does not have a 'register_lakeflow_source' function."
        )

    return module.register_lakeflow_source


def register(spark: SparkSession, source: str) -> None:
    """Register a source by name.

    Legacy shim for existing code (pipeline templates, SDP deployments). A
    ``lakeflow.connectors`` entry point of that name wins, with the same
    override warning and pickle-by-value side effect as :func:`find_data_source`.
    Otherwise it resolves the pre-merged single-file module and registers the
    ``lakeflow_connect`` format.

    Deprecated — to register a source directly, call
    ``spark.dataSource.register(<Source>DataSource)`` (or
    ``spark.dataSource.register(find_data_source("<source>"))``). There is
    intentionally no class-based path here.

    Args:
        spark: The active SparkSession.
        source: A source name, e.g. ``"gmail"``.

    Raises:
        TypeError: If source is not a string.
        ValueError: If the source name has no source package, or its entry
            point is ambiguous, fails to load, or isn't a :class:`LakeflowSource`
            subclass.
        ModuleNotFoundError: If the source package has no merged module.
        AttributeError: If the merged module lacks ``register_lakeflow_source``.

    Examples:
        >>> register(spark, "gmail")
    """
    if not isinstance(source, str):
        raise TypeError(
            f"register() takes a source name string, got {type(source)}. "
            f"To register a DataSource class, call spark.dataSource.register(...) "
            f"directly (e.g. spark.dataSource.register(GmailDataSource))."
        )
    from_entry_point = _load_entry_point_source(source)
    if from_entry_point is not None:
        spark.dataSource.register(from_entry_point)
        return
    register_fn = _get_register_function(source)
    register_fn(spark)

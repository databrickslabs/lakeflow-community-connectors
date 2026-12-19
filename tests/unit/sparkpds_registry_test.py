import importlib
import os
import sys
import types

import pytest
from unittest.mock import patch, MagicMock

import databricks.labs.community_connector.sparkpds.registry as registry
from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import LakeflowSource
from pyspark.sql.datasource import DataSource


import databricks.labs.community_connector.libs  # noqa: F401  (ensure it is in sys.modules)

FRAMEWORK_PKG = "databricks.labs.community_connector"
FRAMEWORK_WORKER_PKGS = {f"{FRAMEWORK_PKG}.{p}" for p in ("sparkpds", "interface", "libs")}


@pytest.fixture
def registered_by_value():
    """Replace cloudpickle's registration so tests observe it without leaking global state."""
    from pyspark import cloudpickle

    with patch.object(cloudpickle, "register_pickle_by_value") as mock:
        yield mock


def _names(mock):
    return [c.args[0].__name__ for c in mock.call_args_list]


def _patch_entry_points(eps):
    return patch.object(registry.importlib.metadata, "entry_points", return_value=eps)


@pytest.fixture
def no_entry_points():
    """Make the tests independent of whatever 'lakeflow.connectors' is installed."""
    with _patch_entry_points([]):
        yield


class DummyLakeflowConnect(LakeflowConnect):
    pass


class DummyDataSource(DataSource):
    pass


def test_datasource_class_is_not_accepted_by_register():
    # register() is a name-only legacy shim. A DataSource class must be
    # registered via spark.dataSource.register(...) directly, not through here.
    mock_spark = MagicMock()
    with pytest.raises(TypeError, match="register\\(\\) takes a source name string"):
        registry.register(mock_spark, DummyDataSource)
    mock_spark.dataSource.register.assert_not_called()


def test_string_source_uses_generated_module(no_entry_points):
    mock_spark = MagicMock()
    mock_register_fn = MagicMock()
    with patch.object(registry, "_get_register_function", return_value=mock_register_fn) as mock_get_reg:
        registry.register(mock_spark, "zendesk")

    mock_get_reg.assert_called_once_with("zendesk")
    mock_register_fn.assert_called_once_with(mock_spark)


@patch.object(registry, "find_data_source")
@patch.object(registry, "_get_register_function", side_effect=ModuleNotFoundError("no generated module"))
def test_string_source_does_not_fall_back_to_find_data_source(mock_get_reg, mock_find, no_entry_points):
    # The string path is the legacy merged-module path only; it must NOT fall
    # back to find_data_source. The lookup error propagates unchanged.
    mock_spark = MagicMock()
    with pytest.raises(ModuleNotFoundError, match="no generated module"):
        registry.register(mock_spark, "dummy_source")

    mock_find.assert_not_called()
    mock_spark.dataSource.register.assert_not_called()


@patch.object(registry, "find_data_source")
@patch.object(registry, "_get_register_function", side_effect=AttributeError("no register fn"))
def test_string_source_propagates_missing_register_fn(mock_get_reg, mock_find, no_entry_points):
    mock_spark = MagicMock()
    with pytest.raises(AttributeError, match="no register fn"):
        registry.register(mock_spark, "dummy_source")

    mock_find.assert_not_called()
    mock_spark.dataSource.register.assert_not_called()


def test_lakeflow_connect_class_is_not_accepted_by_register():
    # register() takes a name string only; classes (of any kind) are rejected.
    mock_spark = MagicMock()
    with pytest.raises(TypeError, match="register\\(\\) takes a source name string"):
        registry.register(mock_spark, DummyLakeflowConnect)


def test_non_string_source_raises_type_error():
    mock_spark = MagicMock()
    with pytest.raises(TypeError, match="register\\(\\) takes a source name string"):
        registry.register(mock_spark, 42)


def test_find_data_source_returns_source_subclass(no_entry_points):
    ds = registry.find_data_source("example")
    assert issubclass(ds, LakeflowSource)
    assert ds is not LakeflowSource
    assert ds._lakeflow_connect_cls is not None
    # Format name stays "lakeflow_connect" until a source opts out of UC injection.
    assert ds.name() == "lakeflow_connect"


def test_find_data_source_missing_source_raises(no_entry_points):
    with pytest.raises(ValueError, match="not found.*entry point"):
        registry.find_data_source("nonexistent_source_xyz")


def test_find_data_source_respects_package_boundary(no_entry_points):
    # A class from a sibling package whose name is a prefix-superset
    # ("github_enterprise" vs "github") must not satisfy the lookup for the
    # shorter name, even when it sorts first in getmembers() iteration.
    import types

    class AaaEnterpriseDataSource(LakeflowSource):  # sorts first
        _lakeflow_connect_cls = object
    AaaEnterpriseDataSource.__module__ = f"{registry._BASE_PKG}.github_enterprise.x"

    class ZzzGithubDataSource(LakeflowSource):
        _lakeflow_connect_cls = object
    ZzzGithubDataSource.__module__ = f"{registry._BASE_PKG}.github"

    fake_pkg = types.ModuleType("fake_github_pkg")
    fake_pkg.AaaEnterpriseDataSource = AaaEnterpriseDataSource
    fake_pkg.ZzzGithubDataSource = ZzzGithubDataSource

    with patch.object(registry.importlib, "import_module", return_value=fake_pkg):
        assert registry.find_data_source("github") is ZzzGithubDataSource


class _EpDataSource(LakeflowSource):
    _lakeflow_connect_cls = DummyLakeflowConnect


def _fake_entry_point(obj, value="pkg.mod:Cls", dist_name="dist"):
    ep = MagicMock()
    ep.value = value
    if dist_name is None:
        ep.dist = None
    else:
        ep.dist.name = dist_name
    ep.load.return_value = obj
    return ep


def _registry_warnings(caplog):
    return [r.getMessage() for r in caplog.records
            if r.name == registry.logger.name and r.levelname == "WARNING"]


@pytest.mark.parametrize(
    "source_name, overrides_in_tree",
    [("example", True), ("nonexistent_source_xyz", False)],
    ids=["overrides-in-tree", "out-of-tree"],
)
def test_find_data_source_resolves_entry_point(
    source_name, overrides_in_tree, registered_by_value, caplog
):
    ep = _fake_entry_point(_EpDataSource, dist_name="stray-dist")
    with _patch_entry_points([ep]), caplog.at_level("WARNING", logger=registry.logger.name):
        assert registry.find_data_source(source_name) is _EpDataSource

    # The connector's package and the framework are shipped to workers by value.
    assert FRAMEWORK_WORKER_PKGS <= set(_names(registered_by_value))
    assert FRAMEWORK_PKG not in _names(registered_by_value)

    warnings = _registry_warnings(caplog)
    if overrides_in_tree:
        assert len(warnings) == 1
        assert "overrides the in-tree" in warnings[0]
        assert "stray-dist" in warnings[0]
    else:
        assert warnings == []


@pytest.mark.parametrize("error", [ImportError, ValueError])
def test_in_tree_source_exists_is_false_when_find_spec_fails(error):
    with patch.object(registry.importlib.util, "find_spec", side_effect=error("boom")):
        assert registry._in_tree_source_exists("anything") is False


def test_entry_point_override_warning_handles_missing_dist(caplog, registered_by_value):
    ep = _fake_entry_point(_EpDataSource, dist_name=None)
    with _patch_entry_points([ep]), caplog.at_level("WARNING", logger=registry.logger.name):
        assert registry.find_data_source("example") is _EpDataSource
    assert "unknown" in _registry_warnings(caplog)[0]


@pytest.mark.parametrize(
    "bad", [DummyLakeflowConnect, LakeflowSource, "not a class"],
    ids=["other-class", "base-class", "not-a-class"],
)
def test_entry_point_must_be_lakeflow_source_subclass(bad):
    with _patch_entry_points([_fake_entry_point(bad)]):
        with pytest.raises(ValueError, match="must resolve to a LakeflowSource subclass"):
            registry.find_data_source("x")


def test_conflicting_entry_points_raise():
    class Other(LakeflowSource):
        _lakeflow_connect_cls = DummyLakeflowConnect

    a = _fake_entry_point(_EpDataSource, value="a.mod:Cls", dist_name="a")
    b = _fake_entry_point(Other, value="b.mod:Cls", dist_name="b")
    with _patch_entry_points([b, a]):
        with pytest.raises(ValueError, match=r"Multiple .* a \(a.mod:Cls\), b \(b.mod:Cls\)"):
            registry.find_data_source("x")


def test_conflicting_entry_points_name_unknown_dist():
    a = _fake_entry_point(_EpDataSource, value="a.mod:Cls", dist_name=None)
    b = _fake_entry_point(_EpDataSource, value="b.mod:Cls", dist_name="b")
    with _patch_entry_points([a, b]):
        with pytest.raises(ValueError, match=r"\? \(a.mod:Cls\)"):
            registry.find_data_source("x")


def test_duplicate_identical_entry_points_are_not_a_conflict(registered_by_value):
    a = _fake_entry_point(_EpDataSource, value="a.mod:Cls", dist_name="a")
    b = _fake_entry_point(_EpDataSource, value="a.mod:Cls", dist_name="b")
    with _patch_entry_points([a, b]):
        assert registry.find_data_source("x") is _EpDataSource


def test_entry_point_import_failure_is_wrapped():
    ep = _fake_entry_point(None, value="broken.mod:Cls")
    ep.load.side_effect = ImportError("No module named 'broken'")
    with _patch_entry_points([ep]):
        with pytest.raises(ValueError, match="Failed to load entry point 'x'.*broken.mod:Cls") as ei:
            registry.find_data_source("x")
    assert isinstance(ei.value.__cause__, ImportError)


def test_load_entry_point_class_has_no_pickling_side_effect(registered_by_value):
    with _patch_entry_points([_fake_entry_point(_EpDataSource)]):
        assert registry._load_entry_point_class("x") is _EpDataSource
    registered_by_value.assert_not_called()


def test_load_entry_point_class_returns_none_without_entry_point(registered_by_value):
    with _patch_entry_points([]):
        assert registry._load_entry_point_class("x") is None
    registered_by_value.assert_not_called()


def test_resolve_entry_point_loads_then_pickles_by_value(registered_by_value):
    with _patch_entry_points([_fake_entry_point(_EpDataSource)]):
        assert registry._resolve_entry_point("x") is _EpDataSource
    assert FRAMEWORK_WORKER_PKGS <= set(_names(registered_by_value))


def test_resolve_entry_point_without_entry_point_does_not_pickle(registered_by_value):
    with _patch_entry_points([]):
        assert registry._resolve_entry_point("x") is None
    registered_by_value.assert_not_called()


def test_register_by_name_uses_entry_point_without_merged_module(registered_by_value):
    mock_spark = MagicMock()
    with _patch_entry_points([_fake_entry_point(_EpDataSource)]), \
            patch.object(registry, "_get_register_function") as mock_get_reg:
        registry.register(mock_spark, "my_source")
    assert FRAMEWORK_WORKER_PKGS <= set(_names(registered_by_value))
    mock_spark.dataSource.register.assert_called_once_with(_EpDataSource)
    mock_get_reg.assert_not_called()


def test_entry_point_discovery_with_real_distribution_metadata(
    tmp_path, monkeypatch, request, registered_by_value
):
    pkg = tmp_path / "ep_real_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text(
        "from databricks.labs.community_connector.sparkpds import LakeflowSource\n"
        "class RealDataSource(LakeflowSource):\n"
        "    _lakeflow_connect_cls = object\n"
    )
    dist = tmp_path / "ep_real_pkg-0.1.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text("Metadata-Version: 2.1\nName: ep-real-pkg\nVersion: 0.1.0\n")
    (dist / "entry_points.txt").write_text(
        "[lakeflow.connectors]\nep_real = ep_real_pkg:RealDataSource\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    request.addfinalizer(lambda: sys.modules.pop("ep_real_pkg", None))
    importlib.invalidate_caches()

    ds = registry.find_data_source("ep_real")
    assert ds.__name__ == "RealDataSource"
    assert issubclass(ds, LakeflowSource)
    assert set(_names(registered_by_value)) == {"ep_real_pkg"} | FRAMEWORK_WORKER_PKGS


def _make_modules(monkeypatch, modules):
    """Install fake modules; ``modules`` maps name -> whether it has a ``__file__``."""
    for name, has_file in modules.items():
        module = types.ModuleType(name)
        if has_file:
            module.__file__ = f"/fake/{name}.py"
        monkeypatch.setitem(sys.modules, name, module)


@pytest.mark.parametrize(
    "module_name, fake_modules, expected_root",
    [
        pytest.param(  # PEP 420 namespaces have no __file__
            "nsx.acme.pkg.src",
            {"nsx": False, "nsx.acme": False, "nsx.acme.pkg": True, "nsx.acme.pkg.src": True},
            "nsx.acme.pkg",
            id="pep420-namespace",
        ),
        pytest.param(  # pkgutil-style "databricks" / "databricks.labs" do have a __file__
            "databricks.labs.acme.src",
            {"databricks": True, "databricks.labs": True,
             "databricks.labs.acme": True, "databricks.labs.acme.src": True},
            "databricks.labs.acme",
            id="pkgutil-shared-namespace",
        ),
        pytest.param(
            "plainpkg.src", {"plainpkg": True, "plainpkg.src": True}, "plainpkg",
            id="plain-top-level-package",
        ),
        pytest.param("ghost.mod", {}, None, id="module-not-in-sys-modules"),
        pytest.param(  # in-tree connectors are not registered by value
            f"{FRAMEWORK_PKG}.sources.foo", {}, None, id="inside-framework-package",
        ),
    ],
)
def test_pickle_by_value_registers_expected_roots(
    module_name, fake_modules, expected_root, monkeypatch, registered_by_value
):
    _make_modules(monkeypatch, fake_modules)

    source_cls = type(
        "Src", (LakeflowSource,),
        {"_lakeflow_connect_cls": DummyLakeflowConnect, "__module__": module_name},
    )
    registry._pickle_by_value(source_cls)

    expected = FRAMEWORK_WORKER_PKGS | ({expected_root} if expected_root else set())
    names = _names(registered_by_value)
    assert set(names) == expected
    assert len(names) == len(expected)  # no duplicate registrations


def test_find_data_source_logs_resolving_distribution(registered_by_value, caplog):
    ep = _fake_entry_point(_EpDataSource, dist_name="my-dist")
    ep.dist.version = "1.2.3"
    with _patch_entry_points([ep]), caplog.at_level("INFO", logger=registry.logger.name):
        registry.find_data_source("nonexistent_source_xyz")
    infos = [r.getMessage() for r in caplog.records if r.levelname == "INFO"]
    assert any("my-dist" in m and "1.2.3" in m for m in infos)


def test_pickle_by_value_survives_package_removal(tmp_path, monkeypatch):
    from pyspark import cloudpickle

    pkg = tmp_path / "byval_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text(
        "class Conn:\n    def hello(self):\n        return 'hi'\n"
    )
    with monkeypatch.context() as mp:
        mp.syspath_prepend(str(tmp_path))
        module = importlib.import_module("byval_pkg")
        try:
            registry._pickle_by_value(module.Conn)
            payload = cloudpickle.dumps(module.Conn)
        finally:
            cloudpickle.unregister_pickle_by_value(module)
            for name in FRAMEWORK_WORKER_PKGS:
                cloudpickle.unregister_pickle_by_value(sys.modules[name])
            sys.modules.pop("byval_pkg", None)

    importlib.invalidate_caches()
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("byval_pkg")
    assert cloudpickle.loads(payload)().hello() == "hi"


_DUMP_SCRIPT = """
import sys
from pyspark import cloudpickle
from databricks.labs.community_connector.sparkpds import registry
from byval_src import SrcDataSource

registry._pickle_by_value(SrcDataSource)
open(sys.argv[1], "wb").write(cloudpickle.dumps(SrcDataSource))
"""

_LOAD_SCRIPT = """
import sys
import importlib.abc

class _Block(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name.startswith("databricks.labs.community_connector") or name == "byval_src":
            raise ModuleNotFoundError(f"blocked: {name}")

sys.modules.pop("byval_src", None)
for mod in [m for m in sys.modules if m.startswith("databricks.labs.community_connector")]:
    del sys.modules[mod]
sys.meta_path.insert(0, _Block())

from pyspark import cloudpickle
cls = cloudpickle.loads(open(sys.argv[1], "rb").read())
assert cls.__name__ == "SrcDataSource"
assert cls._lakeflow_connect_cls.__name__ == "SrcConnect"
assert [c.__name__ for c in cls.__mro__ if c.__name__ == "LakeflowSource"]
"""


def test_pickle_by_value_round_trips_lakeflow_source_without_framework(tmp_path):
    """A real LakeflowSource subclass loads in a process that cannot import the framework."""
    import subprocess

    (tmp_path / "byval_src.py").write_text(
        "from databricks.labs.community_connector.interface import LakeflowConnect\n"
        "from databricks.labs.community_connector.sparkpds import LakeflowSource\n"
        "class SrcConnect(LakeflowConnect):\n"
        "    pass\n"
        "class SrcDataSource(LakeflowSource):\n"
        "    _lakeflow_connect_cls = SrcConnect\n"
    )
    payload = tmp_path / "payload.pkl"
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(tmp_path), *sys.path])}
    for script in (_DUMP_SCRIPT, _LOAD_SCRIPT):
        result = subprocess.run(
            [sys.executable, "-c", script, str(payload)],
            env=env, capture_output=True, text=True, check=False,
            cwd=tmp_path,
        )
        assert result.returncode == 0, result.stderr


def test_worker_packages_cover_what_the_datasource_imports():
    """Every framework subpackage the worker-side code imports must be pickled by value.

    A subpackage missing from ``_FRAMEWORK_WORKER_PACKAGES`` only fails on a cluster
    whose workers cannot import the installed wheel, so catch it here instead.
    """
    import json
    import subprocess

    script = (
        "import sys, json\n"
        "import databricks.labs.community_connector.sparkpds.lakeflow_datasource\n"
        "import databricks.labs.community_connector.sparkpds.ingestion_agent_datasource\n"
        "import databricks.labs.community_connector.interface\n"
        f"prefix = {FRAMEWORK_PKG + '.'!r}\n"
        "print(json.dumps(sorted({k[len(prefix):].split('.')[0]\n"
        "                         for k in sys.modules if k.startswith(prefix)})))\n"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    result = subprocess.run(
        [sys.executable, "-c", script], env=env, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr
    imported = {f"{FRAMEWORK_PKG}.{name}" for name in json.loads(result.stdout)}
    assert imported <= set(registry._FRAMEWORK_WORKER_PACKAGES), (
        f"Worker-side code imports {sorted(imported - set(registry._FRAMEWORK_WORKER_PACKAGES))}; "
        "add them to _FRAMEWORK_WORKER_PACKAGES in registry.py"
    )


def test_cli_entry_point_group_matches_registry():
    """The CLI cannot import the framework, so it keeps its own copy of the group name."""
    import ast
    import pathlib

    cli = (
        pathlib.Path(__file__).resolve().parents[2]
        / "tools/community_connector/src/databricks/labs/community_connector_cli/cli.py"
    )
    tree = ast.parse(cli.read_text())
    values = [
        node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(getattr(t, "id", None) == "ENTRY_POINT_GROUP" for t in node.targets)
        and isinstance(node.value, ast.Constant)
    ]
    assert values == [registry.ENTRY_POINT_GROUP]

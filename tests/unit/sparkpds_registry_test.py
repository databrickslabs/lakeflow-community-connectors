import importlib
import sys
import types

import pytest
from unittest.mock import patch, MagicMock

import databricks.labs.community_connector.sparkpds.registry as registry
from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sparkpds.lakeflow_datasource import LakeflowSource
from pyspark.sql.datasource import DataSource


_real_pickle_by_value = registry._pickle_by_value


@pytest.fixture(autouse=True)
def mock_pickle_by_value():
    with patch.object(registry, "_pickle_by_value") as mock:
        yield mock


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


def test_string_source_uses_generated_module():
    mock_spark = MagicMock()
    mock_register_fn = MagicMock()
    with patch.object(registry, "_get_register_function", return_value=mock_register_fn) as mock_get_reg:
        registry.register(mock_spark, "zendesk")

    mock_get_reg.assert_called_once_with("zendesk")
    mock_register_fn.assert_called_once_with(mock_spark)


@patch.object(registry, "find_data_source")
@patch.object(registry, "_get_register_function", side_effect=ModuleNotFoundError("no generated module"))
def test_string_source_does_not_fall_back_to_find_data_source(mock_get_reg, mock_find):
    # The string path is the legacy merged-module path only; it must NOT fall
    # back to find_data_source. The lookup error propagates unchanged.
    mock_spark = MagicMock()
    with pytest.raises(ModuleNotFoundError, match="no generated module"):
        registry.register(mock_spark, "dummy_source")

    mock_find.assert_not_called()
    mock_spark.dataSource.register.assert_not_called()


@patch.object(registry, "find_data_source")
@patch.object(registry, "_get_register_function", side_effect=AttributeError("no register fn"))
def test_string_source_propagates_missing_register_fn(mock_get_reg, mock_find):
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


def test_find_data_source_returns_source_subclass():
    ds = registry.find_data_source("example")
    assert issubclass(ds, LakeflowSource)
    assert ds is not LakeflowSource
    assert ds._lakeflow_connect_cls is not None
    # Format name stays "lakeflow_connect" until a source opts out of UC injection.
    assert ds.name() == "lakeflow_connect"


def test_find_data_source_missing_source_raises():
    with pytest.raises(ValueError, match="not found"):
        registry.find_data_source("nonexistent_source_xyz")


def test_find_data_source_respects_package_boundary():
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
    ep.dist.name = dist_name
    ep.load.return_value = obj
    return ep


def _patch_entry_points(eps):
    return patch.object(registry.importlib.metadata, "entry_points", return_value=eps)


def test_find_data_source_prefers_entry_point_over_in_tree():
    ep = _fake_entry_point(_EpDataSource)
    with _patch_entry_points([ep]) as mock_eps:
        assert registry.find_data_source("example") is _EpDataSource
    mock_eps.assert_called_once_with(group="lakeflow.connectors", name="example")


def test_find_data_source_resolves_out_of_tree_name_via_entry_point():
    with _patch_entry_points([_fake_entry_point(_EpDataSource)]):
        assert registry.find_data_source("nonexistent_source_xyz") is _EpDataSource


def test_find_data_source_falls_back_when_no_entry_point():
    with _patch_entry_points([]):
        ds = registry.find_data_source("example")
    assert issubclass(ds, LakeflowSource)
    with _patch_entry_points([]):
        with pytest.raises(ValueError, match="entry point"):
            registry.find_data_source("nonexistent_source_xyz")


def test_entry_point_must_be_lakeflow_source_subclass():
    for bad in (DummyLakeflowConnect, LakeflowSource, "not a class"):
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


def test_duplicate_identical_entry_points_are_not_a_conflict():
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


def test_register_by_name_uses_entry_point_without_merged_module(mock_pickle_by_value):
    mock_spark = MagicMock()
    with _patch_entry_points([_fake_entry_point(_EpDataSource)]), \
            patch.object(registry, "_get_register_function") as mock_get_reg:
        registry.register(mock_spark, "my_source")
    mock_pickle_by_value.assert_called_once_with(_EpDataSource)
    mock_spark.dataSource.register.assert_called_once_with(_EpDataSource)
    mock_get_reg.assert_not_called()


def test_entry_point_discovery_with_real_distribution_metadata(tmp_path, monkeypatch):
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
    monkeypatch.delitem(sys.modules, "ep_real_pkg", raising=False)
    importlib.invalidate_caches()

    ds = registry.find_data_source("ep_real")
    assert ds.__name__ == "RealDataSource"
    assert issubclass(ds, LakeflowSource)

    mock_spark = MagicMock()
    registry.register(mock_spark, "ep_real")
    mock_spark.dataSource.register.assert_called_once_with(ds)


def _registered_by_value(cls):
    from pyspark import cloudpickle

    with patch.object(cloudpickle, "register_pickle_by_value") as mock_reg:
        _real_pickle_by_value(cls)
    return {c.args[0].__name__ for c in mock_reg.call_args_list}


def test_pickle_by_value_registers_connector_and_framework_modules():
    top = _EpDataSource.__module__.split(".")[0]
    assert _registered_by_value(_EpDataSource) == {top, "databricks.labs.community_connector"}
    assert top in sys.modules


def test_pickle_by_value_skips_namespace_package_prefixes(monkeypatch):
    # "nsx" and "nsx.acme" mimic namespace packages (no __file__); "nsx.acme.pkg" is regular.
    for name, has_file in [("nsx", False), ("nsx.acme", False), ("nsx.acme.pkg", True),
                           ("nsx.acme.pkg.src", True)]:
        module = types.ModuleType(name)
        if has_file:
            module.__file__ = f"/fake/{name}.py"
        monkeypatch.setitem(sys.modules, name, module)

    class NsDataSource(LakeflowSource):
        _lakeflow_connect_cls = DummyLakeflowConnect

    NsDataSource.__module__ = "nsx.acme.pkg.src"
    assert _registered_by_value(NsDataSource) == {
        "nsx.acme.pkg", "databricks.labs.community_connector",
    }


def test_pickle_by_value_skips_pkgutil_style_shared_namespaces(monkeypatch):
    # The real "databricks" and "databricks.labs" have a __file__ (pkgutil-style).
    for name in ("databricks", "databricks.labs"):
        assert getattr(sys.modules[name], "__file__", None)
    for name in ("databricks.labs.acme", "databricks.labs.acme.src"):
        module = types.ModuleType(name)
        module.__file__ = f"/fake/{name}.py"
        monkeypatch.setitem(sys.modules, name, module)

    class AcmeDataSource(LakeflowSource):
        _lakeflow_connect_cls = DummyLakeflowConnect

    AcmeDataSource.__module__ = "databricks.labs.acme.src"
    assert _registered_by_value(AcmeDataSource) == {
        "databricks.labs.acme", "databricks.labs.community_connector",
    }


def test_entry_point_overriding_in_tree_source_logs_warning(caplog):
    ep = _fake_entry_point(_EpDataSource, value="pkg.mod:Cls", dist_name="stray-dist")
    with _patch_entry_points([ep]), caplog.at_level("WARNING", logger=registry.logger.name):
        assert registry.find_data_source("example") is _EpDataSource
    assert "overrides the in-tree source" in caplog.text
    assert "pkg.mod:Cls" in caplog.text
    assert "stray-dist" in caplog.text


def test_entry_point_without_in_tree_source_does_not_warn(caplog):
    with _patch_entry_points([_fake_entry_point(_EpDataSource)]), caplog.at_level(
        "WARNING", logger=registry.logger.name
    ):
        assert registry.find_data_source("nonexistent_source_xyz") is _EpDataSource
    assert caplog.text == ""


def test_pickle_by_value_survives_package_removal(tmp_path, monkeypatch):
    from pyspark import cloudpickle

    pkg = tmp_path / "byval_pkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text(
        "class Conn:\n    def hello(self):\n        return 'hi'\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    module = importlib.import_module("byval_pkg")
    try:
        _real_pickle_by_value(module.Conn)
        payload = cloudpickle.dumps(module.Conn)
    finally:
        cloudpickle.unregister_pickle_by_value(module)
        cloudpickle.unregister_pickle_by_value(
            sys.modules["databricks.labs.community_connector"]
        )
        monkeypatch.delitem(sys.modules, "byval_pkg", raising=False)
        monkeypatch.setattr(sys, "path", [p for p in sys.path if p != str(tmp_path)])
        importlib.invalidate_caches()

    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("byval_pkg")
    assert cloudpickle.loads(payload)().hello() == "hi"

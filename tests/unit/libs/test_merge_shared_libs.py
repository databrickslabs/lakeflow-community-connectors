"""Tests for inlining optional shared libs (``libs/<name>.py``) into a
connector's merged single-file source (``tools/scripts/merge_python_source.py``).

SDP can't import modules, so a connector that uses ``libs/resumable.py`` only
works if the merge copies the helper in. These run the real merge for
``collibra`` (the helper's only caller) and check the import detection.
"""

import importlib.util
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[3] / "tools" / "scripts" / "merge_python_source.py"
_spec = importlib.util.spec_from_file_location("merge_python_source", _SCRIPT)
merge = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(merge)

PKG = "databricks.labs.community_connector.libs"


def test_collibra_merge_inlines_the_resumable_helper(tmp_path):
    out = tmp_path / "merged.py"
    merge.merge_files("collibra", output_path=out)
    source = out.read_text()

    compile(source, str(out), "exec")  # the merged file is valid Python
    assert "def resumable_cdc_read(" in source
    assert 'RESUMABLE_WATERMARK = "watermark"' in source
    # The package import is stripped: SDP can't load it.
    assert f"from {PKG}.resumable import" not in source


def _use_real_pyspark(monkeypatch):
    """tests/unit/pipeline replaces ``pyspark`` modules in ``sys.modules`` with
    mocks at import time. Drop any stand-ins for this test only, so the merged
    file imports the real package; monkeypatch puts them back afterwards."""
    import sys  # pylint: disable=import-outside-toplevel
    import types  # pylint: disable=import-outside-toplevel

    for name in [n for n in sys.modules if n == "pyspark" or n.startswith("pyspark.")]:
        if not isinstance(sys.modules[name], types.ModuleType):
            monkeypatch.delitem(sys.modules, name)
    # A real parent package may also have been shadowed under a mocked child.
    if "pyspark.sql" in sys.modules and not hasattr(sys.modules["pyspark.sql"], "__path__"):
        monkeypatch.delitem(sys.modules, "pyspark.sql")


def test_collibra_merged_source_runs_and_registers(tmp_path, monkeypatch):
    """Run the merged file's registration, as SDP does, so a name the inlined
    helper needs but the merge left out fails here rather than in a pipeline."""
    from unittest.mock import MagicMock, patch  # pylint: disable=import-outside-toplevel

    _use_real_pyspark(monkeypatch)
    out = tmp_path / "merged.py"
    merge.merge_files("collibra", output_path=out)
    namespace: dict = {"__name__": "merged_collibra"}
    exec(compile(out.read_text(), str(out), "exec"), namespace)  # noqa: S102
    spark = MagicMock()
    namespace["register_lakeflow_source"](spark)
    spark.dataSource.register.assert_called_once()

    # Names used only inside function bodies (the inlined helper's) resolve
    # when a table is read, so read `assets` once, capped at one page.
    source_cls = spark.dataSource.register.call_args.args[0]
    pages = {"": {"results": [{"id": "a1", "lastModifiedOn": 5}], "nextCursor": "c1"},
             "c1": {"results": [{"id": "a2", "lastModifiedOn": 6}]}}

    def get(_session, url, params=None, timeout=None):
        response = MagicMock(status_code=200)
        response.json.return_value = pages[params.get("cursor", "")]
        return response

    options = {"org": "example", "access_token": "x", "tableName": "assets",
               "max_pages_per_batch": "1"}
    with patch("requests.Session.get", get):
        source = source_cls(options)
        reader = source.simpleStreamReader(source.schema())
        rows, offset = reader.read({})
        assert [r["id"] for r in rows] == ["a1"]
    assert offset["page_token"] == "c1"


def test_supported_import_form_is_detected():
    content = f"from {PKG}.resumable import resumable_cdc_read\n"
    assert merge.get_referenced_shared_libs([content]) == ["resumable"]


def test_multiline_import_is_detected():
    content = f"from {PKG}.resumable import (\n    resumable_cdc_read,\n)\n"
    assert merge.get_referenced_shared_libs([content]) == ["resumable"]


def test_source_without_shared_libs_inlines_nothing():
    assert merge.get_referenced_shared_libs(["import json\n"]) == []


@pytest.mark.parametrize("content", [
    f"from {PKG} import resumable\n",
    f"import {PKG}.resumable\n",
])
def test_other_import_forms_stop_the_merge(content):
    with pytest.raises(merge.SharedLibImportError,
                       match=r"x\.py:1: unsupported import of shared lib 'resumable'"):
        merge.get_referenced_shared_libs([("x.py", content)])


def test_bad_import_error_names_the_source_file_and_line(tmp_path, monkeypatch):
    """merge_files adds the source to the error, and it's an Exception, so
    `merge all` (which catches Exception) reports which source failed."""
    real_read = merge.read_file_content

    def read(path):
        content = real_read(path)
        if str(path).endswith("sources/collibra/collibra.py"):
            content = f"import json\nfrom {PKG} import resumable\n" + content
        return content

    monkeypatch.setattr(merge, "read_file_content", read)
    with pytest.raises(merge.SharedLibImportError) as err:
        merge.merge_files("collibra", output_path=tmp_path / "merged.py")
    assert isinstance(err.value, Exception)
    assert str(err.value).startswith(
        "collibra: src/databricks/labs/community_connector/sources/collibra/collibra.py:2:"
    )


def test_source_without_the_helper_does_not_inline_it(tmp_path):
    out = tmp_path / "merged.py"
    merge.merge_files("example", output_path=out)
    source = out.read_text()
    compile(source, str(out), "exec")
    assert "def resumable_cdc_read(" not in source


def test_unlisted_libs_module_says_to_add_it_to_the_list():
    content = f"from {PKG}.newlib import newlib_fn\n"
    with pytest.raises(merge.SharedLibImportError,
                       match=r"(?s)x\.py:1: imports .*newlib.*add 'newlib' to OPTIONAL_SHARED_LIBS"):
        merge.get_referenced_shared_libs([("x.py", content)])


def test_import_inside_a_function_stops_the_merge():
    content = f"def f():\n    from {PKG}.resumable import resumable_cdc_read\n"
    with pytest.raises(merge.SharedLibImportError, match=r"x\.py:2: .*not in the leading import block"):
        merge.get_referenced_shared_libs([("x.py", content)])


def test_import_after_other_top_level_code_stops_the_merge():
    content = f"import json\nX = 1\nfrom {PKG}.resumable import resumable_cdc_read\n"
    with pytest.raises(merge.SharedLibImportError, match=r"x\.py:3: .*not in the leading import block"):
        merge.get_referenced_shared_libs([("x.py", content)])


def test_import_after_a_docstring_and_other_imports_is_accepted():
    content = f'"""doc"""\nimport json\nfrom {PKG}.resumable import resumable_cdc_read\n'
    assert merge.get_referenced_shared_libs([("x.py", content)]) == ["resumable"]


def test_framework_file_importing_a_shared_lib_stops_the_merge():
    with pytest.raises(merge.SharedLibImportError,
                       match="libs/utils.py:1 imports the shared lib 'resumable'"):
        merge._check_no_nested_shared_lib_imports(
            {"libs/utils.py": f"from {PKG}.resumable import resumable_cdc_read\n"}, {}
        )


def test_shared_lib_importing_another_stops_the_merge():
    with pytest.raises(merge.SharedLibImportError,
                       match="libs/other.py:2 imports the shared lib 'resumable'"):
        merge._check_no_nested_shared_lib_imports(
            {}, {"libs/other.py": f"import json\nfrom {PKG}.resumable import resumable_cdc_read\n"}
        )


def test_current_framework_and_libs_pass_the_nested_import_check():
    root = _SCRIPT.parents[2] / "src" / "databricks" / "labs" / "community_connector"
    framework = {rel: (root / rel).read_text() for rel in merge.ALWAYS_INLINED_FRAMEWORK_FILES}
    libs = {f"libs/{n}.py": (root / "libs" / f"{n}.py").read_text() for n in merge.OPTIONAL_SHARED_LIBS}
    merge._check_no_nested_shared_lib_imports(framework, libs)

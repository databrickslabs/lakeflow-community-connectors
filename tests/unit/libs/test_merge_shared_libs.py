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
    assert '_RESUMABLE_WATERMARK = "watermark"' in source
    # The package import is stripped: SDP can't load it.
    assert f"from {PKG}.resumable import" not in source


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
    with pytest.raises(SystemExit, match="unsupported import of shared lib 'resumable'"):
        merge.get_referenced_shared_libs([content])


def test_source_without_the_helper_does_not_inline_it(tmp_path):
    out = tmp_path / "merged.py"
    merge.merge_files("example", output_path=out)
    source = out.read_text()
    compile(source, str(out), "exec")
    assert "def resumable_cdc_read(" not in source


def test_framework_file_importing_a_shared_lib_stops_the_merge():
    with pytest.raises(SystemExit, match="libs/utils.py imports the shared lib"):
        merge._check_no_nested_shared_lib_imports(
            {"libs/utils.py": f"from {PKG}.resumable import resumable_cdc_read\n"}, {}
        )


def test_shared_lib_importing_another_stops_the_merge():
    with pytest.raises(SystemExit, match="libs/other.py imports the shared lib"):
        merge._check_no_nested_shared_lib_imports(
            {}, {"libs/other.py": f"from {PKG}.resumable import resumable_cdc_read\n"}
        )


def test_current_framework_and_libs_pass_the_nested_import_check():
    root = _SCRIPT.parents[2] / "src" / "databricks" / "labs" / "community_connector"
    framework = {
        rel: (root / rel).read_text()
        for rel in ("libs/utils.py", "interface/lakeflow_connect.py",
                    "interface/supports_partition.py", "interface/supports_namespaces.py",
                    "sparkpds/lakeflow_datasource.py")
    }
    libs = {f"libs/{n}.py": (root / "libs" / f"{n}.py").read_text() for n in merge.OPTIONAL_SHARED_LIBS}
    merge._check_no_nested_shared_lib_imports(framework, libs)

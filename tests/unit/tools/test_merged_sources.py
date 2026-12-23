"""tools/scripts/merge_python_source.py: a merged source must run without this package.

Spark pickles the registered data source to its Python workers, which do not
have ``databricks.labs.community_connector`` installed when the pipeline loads
only the merged file. Any import of the package left in that file fails there.
"""

import importlib.util
import json
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from pyspark import cloudpickle

SCRIPT = Path(__file__).resolve().parents[3] / "tools" / "scripts" / "merge_python_source.py"
_spec = importlib.util.spec_from_file_location("merge_python_source", SCRIPT)
merge = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(merge)

_PACKAGE_IMPORT = re.compile(r"^\s*(from|import)\s+databricks\.labs\b", re.MULTILINE)

# Runs in a fresh interpreter that cannot import databricks.labs, like a Spark
# Python worker: unpickles the data source class, creates it and reads a table.
_WORKER = textwrap.dedent(
    """
    import importlib.abc, json, pickle, sys

    class _Block(importlib.abc.MetaPathFinder):
        def find_spec(self, name, path, target=None):
            if name == "databricks.labs" or name.startswith("databricks.labs."):
                raise ModuleNotFoundError(f"No module named {name!r}")
            return None

    sys.meta_path.insert(0, _Block())
    with open(sys.argv[1], "rb") as f:
        source_cls = pickle.load(f)
    source = source_cls(json.loads(sys.argv[2]))
    reader = source.reader(source.schema())
    rows = [row for p in reader.partitions() for row in reader.read(p)]
    print(len(rows))
    """
)


def _merge(source_name, tmp_path):
    output = tmp_path / f"_generated_{source_name}_python_source.py"
    merge.merge_files(source_name, output)
    return output


@pytest.mark.parametrize("source_name", merge.get_all_sources())
def test_merged_source_does_not_import_the_package(source_name, tmp_path):
    content = _merge(source_name, tmp_path).read_text()
    assert not _PACKAGE_IMPORT.findall(content), [
        line for line in content.splitlines() if _PACKAGE_IMPORT.match(line)
    ]


def test_example_merged_source_runs_on_a_worker_without_the_package(tmp_path):
    spec = importlib.util.spec_from_file_location("merged_example", _merge("example", tmp_path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    registered = []

    class _Registry:
        def register(self, source_cls):
            registered.append(source_cls)

    class _Spark:
        dataSource = _Registry()

    module.register_lakeflow_source(_Spark())
    pickled = tmp_path / "source.pkl"
    pickled.write_bytes(cloudpickle.dumps(registered[0]))

    result = subprocess.run(
        [sys.executable, "-c", _WORKER, str(pickled), json.dumps({"tableName": "products"})],
        capture_output=True,
        text=True,
        check=False,
        cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr
    assert int(result.stdout.strip()) > 0

#!/usr/bin/env python3
"""
Script to merge source files into a single deployable file.
Due to current limitations, the Spark Declarative Pipeline (SDP) does not
support module imports for Python Data Source implementations.

This script combines:
1. src/databricks/labs/community_connector/libs/utils.py (parsing utilities)
2. src/databricks/labs/community_connector/interface/lakeflow_connect.py (LakeflowConnect base class)
2b. src/databricks/labs/community_connector/interface/supports_partition.py (partition support mixins)
2c. src/databricks/labs/community_connector/interface/supports_namespaces.py (namespace support mixin)
3. src/databricks/labs/community_connector/sources/{source_name}/*.py (source library files, in dependency order)
4. src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py (main source connector implementation)
5. src/databricks/labs/community_connector/sparkpds/lakeflow_datasource.py (PySpark data source registration)

Source library files (e.g., github_utils.py, github_schemas.py) are automatically discovered
and included before the main source file. The script analyzes import dependencies to determine
the correct ordering. Cross-file imports within the source directory are automatically removed.

Usage:
    python tools/scripts/merge_python_source.py <source_name>
    python tools/scripts/merge_python_source.py zendesk
    python tools/scripts/merge_python_source.py zendesk -o output/zendesk_merged.py
    python tools/scripts/merge_python_source.py all  # Regenerate all sources
"""

import argparse
import ast
import fnmatch
import json
import re
import sys
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple, Union

# Get the project root directory
SCRIPT_DIR = Path(__file__).parent
PROJECT_ROOT = SCRIPT_DIR.parent.parent
EXCLUDE_CONFIG_PATH = SCRIPT_DIR / "merge_exclude_config.json"

# Reusable framework helpers under libs/ that are inlined ONLY into sources that
# import them (unlike libs/utils.py, which is always inlined). Lets connectors
# share framework code despite SDP's no-import limitation, without bloating the
# merged file of every source that doesn't use it. Each name maps to
# src/databricks/labs/community_connector/libs/<name>.py.
OPTIONAL_SHARED_LIBS = ("resumable",)

# Framework files inlined into every merged source, relative to
# src/databricks/labs/community_connector/. None of them may import an optional
# shared lib (see _check_no_nested_shared_lib_imports).
ALWAYS_INLINED_FRAMEWORK_FILES = (
    "libs/utils.py",
    "interface/lakeflow_connect.py",
    "interface/supports_partition.py",
    "interface/supports_namespaces.py",
    "sparkpds/lakeflow_datasource.py",
)


_LIBS_PACKAGE = "databricks.labs.community_connector.libs"


def _relative(path: Path) -> str:
    """``path`` relative to the project root when it's under it, for messages."""
    try:
        return str(path.resolve().relative_to(PROJECT_ROOT.resolve()))
    except ValueError:
        return str(path)


class SharedLibImportError(Exception):
    """A shared-lib import the merge can't inline. The message names the file
    and line, and merge_files adds the source."""


def _labelled(files: Sequence[Union[str, Tuple[str, str]]]) -> List[Tuple[str, str]]:
    """Accept plain contents or ``(label, content)`` pairs; label plain ones."""
    return [f if isinstance(f, tuple) else ("<string>", f) for f in files]


def _shared_lib_imports(files):
    """Yield ``(lib, label, lineno, found)`` for each import of an optional
    shared lib; ``found`` is None for the supported form, else the offending
    statement."""
    for label, content in _labelled(files):
        tree = ast.parse(content)
        # The leading import block (after an optional module docstring). The
        # merge strips imports from there; one after other top-level code, or
        # inside a function or block, would stay in the merged file and fail.
        header: set = set()
        for i, node in enumerate(tree.body):
            is_docstring = (
                i == 0 and isinstance(node, ast.Expr)
                and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)
            )
            if not (is_docstring or isinstance(node, (ast.Import, ast.ImportFrom))):
                break
            header.add(id(node))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for lib in OPTIONAL_SHARED_LIBS:
                    if node.module == f"{_LIBS_PACKAGE}.{lib}":
                        nested = None if id(node) in header else (
                            f"from {_LIBS_PACKAGE}.{lib} import ... (not in the leading "
                            "import block at the top of the file)"
                        )
                        yield lib, label, node.lineno, nested
                    elif node.module == _LIBS_PACKAGE and any(
                        alias.name == lib for alias in node.names
                    ):
                        yield lib, label, node.lineno, f"from {_LIBS_PACKAGE} import {lib}"
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    for lib in OPTIONAL_SHARED_LIBS:
                        if alias.name == f"{_LIBS_PACKAGE}.{lib}":
                            yield lib, label, node.lineno, f"import {alias.name}"


def get_referenced_shared_libs(
    files: Sequence[Union[str, Tuple[str, str]]],
) -> List[str]:
    """Return the OPTIONAL_SHARED_LIBS that a source's files import.

    Imports are found with ``ast``, so formatting can't hide one. The only
    supported form is ``from databricks.labs.community_connector.libs.<name>
    import ...``: the merge strips exactly that line and inlines the module,
    so its names resolve in the merged file. Any other form that reaches an
    optional shared lib (``from ...libs import <name>``, ``import
    ...libs.<name>``) would leave a package import SDP can't load, so the merge
    stops with an error naming the supported form.

    ``files`` holds file contents, or ``(label, content)`` pairs so an error
    can name the file. No shared lib imports another today, so a single pass
    is enough. The result keeps OPTIONAL_SHARED_LIBS order.
    """
    for label, content in _labelled(files):
        for node in ast.walk(ast.parse(content)):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith(
                f"{_LIBS_PACKAGE}."
            ):
                name = node.module[len(_LIBS_PACKAGE) + 1:]
                if "." not in name and name != "utils" and name not in OPTIONAL_SHARED_LIBS:
                    raise SharedLibImportError(
                        f"{label}:{node.lineno}: imports `{node.module}`, which isn't listed "
                        "as a shared lib.\n"
                        f"  Fix: add '{name}' to OPTIONAL_SHARED_LIBS in "
                        "tools/scripts/merge_python_source.py so the merge can inline it."
                    )
    referenced = set()
    for lib, label, lineno, found in _shared_lib_imports(files):
        if found is not None:
            raise SharedLibImportError(
                f"{label}:{lineno}: unsupported import of shared lib '{lib}': `{found}`.\n"
                f"  Fix: write `from {_LIBS_PACKAGE}.{lib} import <names>` with the other "
                "imports at the top of the file, before any code, so the merge can "
                "inline it; other forms leave a package import that SDP cannot load."
            )
        referenced.add(lib)
    return [lib for lib in OPTIONAL_SHARED_LIBS if lib in referenced]


def _check_no_nested_shared_lib_imports(
    framework_files: Dict[str, str], shared_libs: Dict[str, str]
) -> None:
    """Stop the merge if an always-inlined framework file or a shared lib
    itself imports an optional shared lib.

    Shared libs are only detected in a source and its own library files, and
    they're inlined in OPTIONAL_SHARED_LIBS order with no dependency walk. A
    framework file or lib that imported one would leave its names undefined
    in some merged sources, so fail here instead of at SDP runtime.
    """
    for lib, label, lineno, _ in _shared_lib_imports(
        list({**framework_files, **shared_libs}.items())
    ):
        raise SharedLibImportError(
            f"{label}:{lineno} imports the shared lib '{lib}'. Shared libs may only "
            "be imported by connector sources; nested shared-lib imports aren't "
            "supported by the merge yet."
        )


def load_exclude_config() -> Dict:
    """
    Load the exclude configuration from merge_exclude_config.json.

    Returns:
        Dictionary with 'global_exclude' and 'source_exclude' keys.
    """
    if not EXCLUDE_CONFIG_PATH.exists():
        return {"global_exclude": [], "source_exclude": {}}

    with open(EXCLUDE_CONFIG_PATH, "r") as f:
        return json.load(f)


def should_exclude_file(filename: str, source_name: str, exclude_config: Dict) -> bool:
    """
    Check if a file should be excluded from merging.

    Args:
        filename: The name of the file to check.
        source_name: The name of the source connector.
        exclude_config: The loaded exclude configuration.

    Returns:
        True if the file should be excluded, False otherwise.
    """
    # Check global exclude patterns
    for pattern in exclude_config.get("global_exclude", []):
        if fnmatch.fnmatch(filename, pattern):
            return True

    # Check source-specific excludes
    source_excludes = exclude_config.get("source_exclude", {}).get(source_name, [])
    if filename in source_excludes:
        return True

    return False


def find_lakeflow_connect_class(source_content: str, source_name: str) -> str:
    """
    Find the LakeflowConnect implementation class name in the source file.

    Source connectors must define a class that inherits from LakeflowConnect:
        class MyConnectorLakeflowConnect(LakeflowConnect):
            ...

    Args:
        source_content: The content of the source connector file.
        source_name: The name of the source (for error messages).

    Returns:
        The name of the LakeflowConnect implementation class.

    Raises:
        ValueError: If no LakeflowConnect implementation is found.
        ValueError: If multiple LakeflowConnect implementations are found.
    """
    # Pattern: class SomeName(LakeflowConnect, ...):
    # Matches classes that inherit from LakeflowConnect (possibly with additional bases)
    subclass_pattern = r"^class\s+(\w+)\s*\([^)]*\bLakeflowConnect\b[^)]*\)\s*:"
    matches = re.findall(subclass_pattern, source_content, re.MULTILINE)

    if len(matches) == 0:
        raise ValueError(
            f"No LakeflowConnect implementation found in {source_name}.py. "
            f"Expected a class definition like: class MyLakeflowConnect(LakeflowConnect):"
        )

    if len(matches) > 1:
        raise ValueError(
            f"Multiple LakeflowConnect implementations found in {source_name}.py: {matches}. "
            f"Expected exactly one class that inherits from LakeflowConnect."
        )

    return matches[0]


def get_all_sources() -> List[str]:
    """
    Discover all available source connectors.
    
    Returns a list of source names that have a {source_name}.py file
    in their directory (excluding 'interface').
    """
    sources_dir = PROJECT_ROOT / "src" / "databricks" / "labs" / "community_connector" / "sources"
    sources = []
    
    for source_dir in sources_dir.iterdir():
        if source_dir.is_dir() and source_dir.name != "interface":
            source_file = source_dir / f"{source_dir.name}.py"
            if source_file.exists():
                sources.append(source_dir.name)
    
    return sorted(sources)


def get_source_lib_files(source_name: str) -> List[Path]:
    """
    Discover additional Python library files in a source directory.

    These are Python files other than __init__.py, the main source file,
    generated files (_generated_*), and files excluded via merge_exclude_config.json.

    This function also recursively discovers files in subdirectories (e.g., handlers/).

    Args:
        source_name: Name of the source (e.g., "github")

    Returns:
        List of Path objects for library files, ordered by import dependencies.
    """
    source_dir = (
        PROJECT_ROOT / "src" / "databricks" / "labs" / "community_connector" 
        / "sources" / source_name
    )
    
    lib_files = []
    main_file = f"{source_name}.py"
    exclude_config = load_exclude_config()

    # Use rglob to recursively find all Python files
    for py_file in source_dir.rglob("*.py"):
        filename = py_file.name
        # Get relative path from source_dir for checking subdirectories
        rel_path = py_file.relative_to(source_dir)

        # Skip main source file, __init__.py, and generated files
        if filename == main_file or filename == "__init__.py" or filename.startswith("_generated_"):
            continue
        # Skip files matching exclude patterns from config
        if should_exclude_file(filename, source_name, exclude_config):
            continue
        # Skip files in special directories (configs, build artifacts, etc.)
        _SKIP_DIRS = {"configs", "build", "dist", ".venv", "venv", "__pycache__"}
        if any(part.startswith(".") or part in _SKIP_DIRS for part in rel_path.parts):
            continue
        lib_files.append(py_file)

    if not lib_files:
        return []

    # Order files by import dependencies using topological sort
    return order_by_dependencies(lib_files, source_name)


def order_by_dependencies(files: List[Path], source_name: str) -> List[Path]:
    """
    Order files by their import dependencies (topological sort).

    Files that are imported by others come first. This ensures that when
    merged, all dependencies are defined before they are used.

    Args:
        files: List of Python file paths to order.
        source_name: Name of the source (for import pattern matching).

    Returns:
        List of files in dependency order (dependencies first).
    """
    source_dir = (
        PROJECT_ROOT
        / "src"
        / "databricks"
        / "labs"
        / "community_connector"
        / "sources"
        / source_name
    )

    # Build a map of module path -> file path
    # e.g., "github_utils" -> Path(...), "handlers.base" -> Path(...)
    module_to_file = {}
    for f in files:
        # Get relative path from source_dir without .py extension
        rel_path = f.relative_to(source_dir)
        # Convert path to module notation (e.g., "handlers/base.py" -> "handlers.base")
        module_path = str(rel_path.with_suffix("")).replace("/", ".").replace("\\", ".")
        module_to_file[module_path] = f
        # Also add just the filename stem for backward compatibility with simple imports
        module_to_file[f.stem] = f

    # Build dependency graph: file -> set of files it depends on
    dependencies = {f: set() for f in files}

    # Pattern to match imports from this source's modules (including submodules)
    # e.g., "from databricks.labs.community_connector.sources.github.github_utils import ..."
    # e.g., "from databricks.labs.community_connector.sources.zoho_crm.handlers.base import ..."
    import_pattern = re.compile(
        rf"from\s+databricks\.labs\.community_connector\.sources\.{source_name}\.([\w.]+)"
    )
    
    for f in files:
        content = read_file_content(f)
        matches = import_pattern.findall(content)
        for module_path in matches:
            # module_path could be "handlers.base" or just "zoho_client"
            # We need to find the actual module file (strip any class/function imports)
            # For "handlers.base", we want "handlers.base" -> handlers/base.py
            # For "handlers", we might be importing from __init__.py which we skip

            # Try full path first, then progressively shorter paths
            parts = module_path.split(".")
            for i in range(len(parts), 0, -1):
                candidate = ".".join(parts[:i])
                if candidate in module_to_file:
                    dep_file = module_to_file[candidate]
                    if dep_file != f:  # Don't add self-dependency
                        dependencies[f].add(dep_file)
                    break
    
    # Topological sort using Kahn's algorithm
    # Calculate in-degree (number of files that depend on each file)
    in_degree = {f: 0 for f in files}
    for f, deps in dependencies.items():
        for dep in deps:
            # dep is depended upon by f, so dep should come first
            pass  # We need reverse: who depends on whom
    
    # Reverse the graph: file -> set of files that depend on it
    depended_by = {f: set() for f in files}
    for f, deps in dependencies.items():
        for dep in deps:
            depended_by[dep].add(f)
    
    # Calculate in-degree based on dependencies
    in_degree = {f: len(deps) for f, deps in dependencies.items()}
    
    # Start with files that have no dependencies
    queue = [f for f in files if in_degree[f] == 0]
    result = []
    
    while queue:
        # Sort queue for deterministic output
        queue.sort(key=lambda x: x.name)
        current = queue.pop(0)
        result.append(current)
        
        # Reduce in-degree for files that depend on current
        for dependent in depended_by[current]:
            in_degree[dependent] -= 1
            if in_degree[dependent] == 0:
                queue.append(dependent)
    
    # Check for cycles
    if len(result) != len(files):
        remaining = [f.name for f in files if f not in result]
        raise ValueError(
            f"Circular import dependency detected in source '{source_name}' "
            f"involving files: {remaining}"
        )
    
    return result


def read_file_content(file_path: Path) -> str:
    """Read and return the content of a file."""
    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    with open(file_path, "r") as f:
        return f.read()


def extract_imports_and_code(content: str) -> tuple:
    """
    Extract import statements and remaining code from content.

    Returns:
        Tuple of (list of import lines, remaining code)
    """
    lines = content.split("\n")
    import_lines = []
    code_lines = []
    in_imports = True

    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()

        # Skip docstrings and comments at the beginning of the file.
        # We only treat them specially while we are still in the initial
        # "import section" (in_imports == True). Once we have seen real
        # code, docstrings are kept as-is.
        if stripped.startswith('"""') or stripped.startswith("'''"):
            quote = '"""' if stripped.startswith('"""') else "'''"
            if in_imports:
                # Skip leading module docstring entirely (may be multi-line)
                # Check if docstring closes on the same line (after the opening quotes)
                rest_of_line = stripped[3:]
                if quote in rest_of_line:
                    # Single-line docstring like """Some text"""
                    i += 1
                    continue
                # Multi-line docstring: skip until we find closing quotes
                i += 1
                while i < len(lines):
                    if quote in lines[i]:
                        i += 1
                        break
                    i += 1
                continue
            else:
                # Inner/function/class docstrings are part of the code
                code_lines.append(line)
                i += 1
                continue

        # Check if this is a *top-level* import line.
        # We deliberately:
        #   - only look for imports while in_imports is True, so imports
        #     inside functions/methods remain in the code section, and
        #   - require the line to be unindented (start at column 0),
        #     so that docstring lines such as "    from the provided ..."
        #     are not mis‑classified as imports.
        if in_imports and line.startswith(("import ", "from ")):
            # Handle multiline imports
            full_import = line
            # Count parentheses in the full import so far
            open_parens = full_import.count("(")
            close_parens = full_import.count(")")

            # Continue if line ends with backslash or has unclosed parentheses
            while line.rstrip().endswith("\\") or (open_parens > close_parens):
                i += 1
                if i < len(lines):
                    line = lines[i]
                    full_import += "\n" + line
                    open_parens = full_import.count("(")
                    close_parens = full_import.count(")")
                else:
                    break
            import_lines.append(full_import)
            in_imports = True
        elif stripped and not stripped.startswith("#"):
            # Non-empty, non-comment line that's not an import
            in_imports = False
            code_lines.append(line)
        else:
            # Empty line or comment
            if in_imports and not import_lines:
                # Skip leading empty lines/comments before any imports
                pass
            elif in_imports and stripped.startswith("#"):
                # Skip comments in import section
                pass
            else:
                # Keep empty lines and comments in code section
                if not in_imports:
                    code_lines.append(line)

        i += 1

    return import_lines, "\n".join(code_lines)


def _collect_alias_assignments(imp_stripped: str, alias_assignments: List[str]) -> None:
    """Extract ``as`` aliases from a skipped internal import and append assignment lines.

    For an import like ``from ...base_r4 import _patient as _base_patient, FOO as BAR``
    this appends ``_base_patient = _patient`` and ``BAR = FOO`` to *alias_assignments*.
    Non-aliased names are ignored since they are already available by their original name
    once the defining module is inlined.
    """
    imp_normalized = " ".join(imp_stripped.split())
    if " import " not in imp_normalized:
        return
    imports_part = imp_normalized.split(" import ", 1)[1].strip()
    if imports_part.startswith("(") and imports_part.endswith(")"):
        imports_part = imports_part[1:-1].strip()
    for name in imports_part.split(","):
        name = re.sub(r"#.*", "", name).strip()
        if not name:
            continue
        if " as " in name:
            original, alias = name.split(" as ", 1)
            alias_assignments.append(f"{alias.strip()} = {original.strip()}")


def deduplicate_imports(
    import_lists: List[List[str]],
) -> tuple:
    """
    Deduplicate and merge imports from multiple sources.

    Merges imports from the same module (e.g., 'from x import a' and 'from x import b'
    becomes 'from x import a, b') and sorts by module name.

    Returns:
        Tuple of (list of import lines, list of alias assignment lines).
        Alias assignments are needed when a skipped internal import used an
        ``as`` alias (e.g., ``from ...base_r4 import _patient as _base_patient``).
        The caller should emit these as code lines (e.g., ``_base_patient = _patient``)
        so the alias remains available at runtime.
    """
    # Imports to skip (internal imports that won't work in merged file)
    skip_patterns = [
        "from databricks.labs.community_connector.libs.utils import",
        "from databricks.labs.community_connector.sparkpds.lakeflow_datasource import",
        "from databricks.labs.community_connector.sources.",
        "from databricks.labs.community_connector.interface",
    ] + [
        # Optional shared libs are inlined when a source imports them, so their
        # imports must be stripped like the always-inlined libs.utils above.
        f"from databricks.labs.community_connector.libs.{lib} import"
        for lib in OPTIONAL_SHARED_LIBS
    ]

    # Track 'from X import Y' style imports to merge them
    from_imports = {}  # module -> set of imported names
    # Track 'import X' style imports and wildcard imports separately
    simple_imports = set()
    wildcard_imports = {}  # module -> full import statement
    # Alias assignments from skipped internal imports
    alias_assignments = []

    for import_list in import_lists:
        for imp in import_list:
            imp_stripped = imp.strip()
            if not imp_stripped:
                continue

            # Check if we should skip this import
            should_skip = any(
                imp_stripped.startswith(pattern) for pattern in skip_patterns
            )
            if should_skip:
                _collect_alias_assignments(imp_stripped, alias_assignments)
                continue

            # Handle 'from X import Y' style imports
            if imp_stripped.startswith("from "):
                # Parse the import statement
                # Handle multiline imports by joining them
                imp_normalized = " ".join(imp_stripped.split())

                if " import " in imp_normalized:
                    parts = imp_normalized.split(" import ", 1)
                    module = parts[0].replace("from ", "").strip()
                    imports_part = parts[1].strip()

                    # Handle wildcard imports specially
                    if imports_part == "*":
                        wildcard_imports[module] = imp_stripped
                    # Handle parenthesized imports
                    elif imports_part.startswith("(") and imports_part.endswith(")"):
                        imports_part = imports_part[1:-1].strip()
                        imported_names = [
                            name.strip()
                            for name in imports_part.split(",")
                            if name.strip()
                        ]
                        if module not in from_imports:
                            from_imports[module] = set()
                        from_imports[module].update(imported_names)
                    else:
                        # Handle comma-separated imports
                        imported_names = [
                            name.strip()
                            for name in imports_part.split(",")
                            if name.strip()
                        ]
                        if module not in from_imports:
                            from_imports[module] = set()
                        from_imports[module].update(imported_names)
            # Handle 'import X' style imports
            else:
                simple_imports.add(imp_stripped)

    # Categorize imports into standard library and third-party
    stdlib_modules = {
        "__future__",
        "sys",
        "os",
        "re",
        "json",
        "typing",
        "pathlib",
        "argparse",
        "datetime",
        "time",
        "collections",
        "itertools",
        "functools",
        "dataclasses",
        "enum",
        "abc",
        "io",
        "copy",
        "pickle",
        "decimal",
    }

    def get_base_module(module_name):
        """Extract the base module name from a dotted module path."""
        return module_name.split(".")[0]

    def is_stdlib(module_name):
        """Check if a module is from the standard library."""
        return get_base_module(module_name) in stdlib_modules

    # Build the final import list
    stdlib_from_imports = []
    thirdparty_from_imports = []
    stdlib_simple_imports = []
    thirdparty_simple_imports = []

    # Process 'from X import Y' imports
    for module in sorted(from_imports.keys()):
        # Skip if there's a wildcard import for this module
        if module in wildcard_imports:
            continue

        imported_names = sorted(from_imports[module])
        # Format the import statement
        if len(imported_names) == 1:
            import_stmt = f"from {module} import {imported_names[0]}"
        elif len(imported_names) <= 3:
            # Short list: single line
            import_stmt = f"from {module} import {', '.join(imported_names)}"
        else:
            # Long list: use parentheses and multiple lines for readability
            import_stmt = (
                f"from {module} import (\n    "
                + ",\n    ".join(imported_names)
                + ",\n)"
            )

        if is_stdlib(module):
            stdlib_from_imports.append(import_stmt)
        else:
            thirdparty_from_imports.append(import_stmt)

    # Add wildcard imports
    for module in sorted(wildcard_imports.keys()):
        if is_stdlib(module):
            stdlib_from_imports.append(wildcard_imports[module])
        else:
            thirdparty_from_imports.append(wildcard_imports[module])

    # Process 'import X' imports
    for imp in sorted(simple_imports):
        module = imp.split()[1].split(".")[0]
        if is_stdlib(module):
            stdlib_simple_imports.append(imp)
        else:
            thirdparty_simple_imports.append(imp)

    # Combine all imports in the correct order
    result = []

    # Standard library imports
    if stdlib_from_imports or stdlib_simple_imports:
        result.extend(stdlib_from_imports)
        result.extend(stdlib_simple_imports)

    # Empty line between stdlib and third-party
    if (stdlib_from_imports or stdlib_simple_imports) and (
        thirdparty_from_imports or thirdparty_simple_imports
    ):
        result.append("")

    # Third-party imports
    if thirdparty_from_imports or thirdparty_simple_imports:
        result.extend(thirdparty_from_imports)
        result.extend(thirdparty_simple_imports)

    return result, alias_assignments


def merge_files(source_name: str, output_path: Optional[Path] = None) -> str:
    """
    Merge source files into a single file.

    Args:
        source_name: Name of the source (e.g., "zendesk", "example")
        output_path: Optional output file path. If None, saves to sources/{source_name}/_generated_{source_name}_python_source.py

    Returns:
        The merged content as a string
    """
    # Define file paths
    src_base = PROJECT_ROOT / "src" / "databricks" / "labs" / "community_connector"
    framework_paths = {rel: src_base / rel for rel in ALWAYS_INLINED_FRAMEWORK_FILES}
    utils_path = framework_paths["libs/utils.py"]
    interface_path = framework_paths["interface/lakeflow_connect.py"]
    partition_path = framework_paths["interface/supports_partition.py"]
    namespaces_path = framework_paths["interface/supports_namespaces.py"]
    source_path = src_base / "sources" / source_name / f"{source_name}.py"
    lakeflow_source_path = framework_paths["sparkpds/lakeflow_datasource.py"]

    # If no output path specified, use default location in source directory
    if output_path is None:
        output_path = (
            src_base / "sources" / source_name / f"_generated_{source_name}_python_source.py"
        )

    # Discover additional library files in the source directory
    lib_files = get_source_lib_files(source_name)

    try:
        # Read all files
        framework_contents = {rel: read_file_content(path) for rel, path in framework_paths.items()}
        utils_content = framework_contents["libs/utils.py"]
        interface_content = framework_contents["interface/lakeflow_connect.py"]
        partition_content = framework_contents["interface/supports_partition.py"]
        namespaces_content = framework_contents["interface/supports_namespaces.py"]
        source_content = read_file_content(source_path)
        lakeflow_source_content = framework_contents["sparkpds/lakeflow_datasource.py"]

        # Read library files
        lib_contents = []
        for lib_file in lib_files:
            lib_contents.append((lib_file, read_file_content(lib_file)))

        # Detect optional shared libs (libs/<name>.py) imported by the source or
        # its library files. Only imported ones are inlined; each is read once.
        all_shared_libs = {
            name: read_file_content(src_base / "libs" / f"{name}.py")
            for name in OPTIONAL_SHARED_LIBS
        }
        try:
            shared_lib_names = get_referenced_shared_libs(
                [(_relative(source_path), source_content)]
                + [(_relative(Path(f)), c) for f, c in lib_contents]
            )
            _check_no_nested_shared_lib_imports(
                framework_contents,
                {f"libs/{name}.py": content for name, content in all_shared_libs.items()},
            )
        except SharedLibImportError as e:
            raise SharedLibImportError(f"{source_name}: {e}") from None
        shared_lib_contents = [(name, all_shared_libs[name]) for name in shared_lib_names]
    except FileNotFoundError as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)

    # Log files being merged
    print(f"Merging files for source: {source_name}", file=sys.stderr)
    print(f"- utils.py: {utils_path}", file=sys.stderr)
    print(f"- lakeflow_connect.py: {interface_path}", file=sys.stderr)
    print(f"- supports_partition.py: {partition_path}", file=sys.stderr)
    print(f"- supports_namespaces.py: {namespaces_path}", file=sys.stderr)
    if lib_files:
        for lib_file in lib_files:
            print(f"- {lib_file.name}: {lib_file}", file=sys.stderr)
    print(f"- {source_name}.py: {source_path}", file=sys.stderr)
    print(f"- lakeflow_datasource.py: {lakeflow_source_path}", file=sys.stderr)

    # Find the LakeflowConnect implementation class name in the source
    lakeflow_connect_class = find_lakeflow_connect_class(source_content, source_name)
    print(f"- LakeflowConnect implementation: {lakeflow_connect_class}", file=sys.stderr)

    # Extract imports and code from each file
    utils_imports, utils_code = extract_imports_and_code(utils_content)
    interface_imports, interface_code = extract_imports_and_code(interface_content)
    partition_imports, partition_code = extract_imports_and_code(partition_content)
    namespaces_imports, namespaces_code = extract_imports_and_code(namespaces_content)
    source_imports, source_code = extract_imports_and_code(source_content)
    lakeflow_imports, lakeflow_code = extract_imports_and_code(lakeflow_source_content)

    # Extract imports and code from library files
    lib_imports_and_code = []
    for lib_file, content in lib_contents:
        lib_imports, lib_code = extract_imports_and_code(content)
        lib_imports_and_code.append((lib_file, lib_imports, lib_code))

    # Extract imports and code from optional shared libs.
    shared_lib_imports_and_code = []
    for name, content in shared_lib_contents:
        shared_imports, shared_code = extract_imports_and_code(content)
        shared_lib_imports_and_code.append((name, shared_imports, shared_code))

    # Replace the LakeflowConnectImpl alias with the actual implementation class.
    # The placeholder line in lakeflow_datasource.py is:
    #   LakeflowConnectImpl = LakeflowConnect  # __LAKEFLOW_CONNECT_IMPL__
    # We replace it with:
    #   LakeflowConnectImpl = ActualClassName
    placeholder_pattern = (
        r"LakeflowConnectImpl\s*=\s*LakeflowConnect\s*#\s*__LAKEFLOW_CONNECT_IMPL__"
    )
    replacement = f"LakeflowConnectImpl = {lakeflow_connect_class}"
    lakeflow_code, num_replacements = re.subn(placeholder_pattern, replacement, lakeflow_code)

    if num_replacements == 0:
        raise ValueError(
            "Failed to find the LakeflowConnectImpl placeholder in lakeflow_datasource.py. "
            "Expected line: LakeflowConnectImpl = LakeflowConnect  # __LAKEFLOW_CONNECT_IMPL__"
        )
    if num_replacements > 1:
        raise ValueError(
            f"Found {num_replacements} LakeflowConnectImpl placeholders in lakeflow_datasource.py. "
            "Expected exactly one placeholder."
        )

    # Remove # fmt: off and # fmt: on comments (and any immediately following empty lines)
    # These are only needed in the source file to prevent formatter issues
    lakeflow_code_lines = lakeflow_code.split("\n")
    filtered_lines = []
    skip_next_empty = False
    for line in lakeflow_code_lines:
        if line.strip() in ("# fmt: off", "# fmt: on"):
            skip_next_empty = True
            continue
        if skip_next_empty and not line.strip():
            skip_next_empty = False
            continue
        skip_next_empty = False
        filtered_lines.append(line)
    lakeflow_code = "\n".join(filtered_lines)

    # Deduplicate and organize all imports
    all_import_lists = [utils_imports, interface_imports, partition_imports, namespaces_imports]
    for _, shared_imports, _ in shared_lib_imports_and_code:
        all_import_lists.append(shared_imports)
    for _, lib_imports, _ in lib_imports_and_code:
        all_import_lists.append(lib_imports)
    all_import_lists.extend([source_imports, lakeflow_imports])
    all_imports, alias_assignments = deduplicate_imports(all_import_lists)

    # Build the merged content
    merged_lines = []

    # Header
    merged_lines.append("# " + "=" * 78)
    merged_lines.append(f"# Merged Lakeflow Source: {source_name}")
    merged_lines.append("# " + "=" * 78)
    merged_lines.append(
        "# This file is auto-generated by tools/scripts/merge_python_source.py"
    )
    merged_lines.append(
        "# Do not edit manually. Make changes to the source files instead."
    )
    merged_lines.append("# " + "=" * 78)
    merged_lines.append("")

    # All imports at the top
    if all_imports:
        for imp in all_imports:
            merged_lines.append(imp)
        merged_lines.append("")
        merged_lines.append("")

    # Start the register_lakeflow_source function
    merged_lines.append("def register_lakeflow_source(spark):")
    merged_lines.append('    """Register the Lakeflow Python source with Spark."""')
    merged_lines.append("")

    # Section 1: src/databricks/labs/community_connector/libs/utils.py code
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("    # src/databricks/labs/community_connector/libs/utils.py")
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("")
    # Indent the code
    for line in utils_code.strip().split("\n"):
        if line.strip():  # Only indent non-empty lines
            merged_lines.append("    " + line)
        else:
            merged_lines.append("")
    merged_lines.append("")
    merged_lines.append("")

    # Section 1b: optional shared libs (inlined only when the source imports
    # them). Placed after utils.py so their top-level names are defined before
    # the source code that references them.
    for name, _, shared_code in shared_lib_imports_and_code:
        rel_path = f"src/databricks/labs/community_connector/libs/{name}.py"
        merged_lines.append("    " + "#" * 56)
        merged_lines.append(f"    # {rel_path}")
        merged_lines.append("    " + "#" * 56)
        merged_lines.append("")
        for line in shared_code.strip().split("\n"):
            if line.strip():
                merged_lines.append("    " + line)
            else:
                merged_lines.append("")
        merged_lines.append("")
        merged_lines.append("")

    # Section 2: src/databricks/labs/community_connector/interface/lakeflow_connect.py code
    merged_lines.append("    " + "#" * 56)
    merged_lines.append(
        "    # src/databricks/labs/community_connector/interface/lakeflow_connect.py"
    )
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("")
    for line in interface_code.strip().split("\n"):
        if line.strip():
            merged_lines.append("    " + line)
        else:
            merged_lines.append("")
    merged_lines.append("")
    merged_lines.append("")

    # Section 2b: src/databricks/labs/community_connector/interface/supports_partition.py
    merged_lines.append("    " + "#" * 56)
    merged_lines.append(
        "    # src/databricks/labs/community_connector/interface/supports_partition.py"
    )
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("")
    for line in partition_code.strip().split("\n"):
        if line.strip():
            merged_lines.append("    " + line)
        else:
            merged_lines.append("")
    merged_lines.append("")
    merged_lines.append("")

    # Section 2c: src/databricks/labs/community_connector/interface/supports_namespaces.py
    merged_lines.append("    " + "#" * 56)
    merged_lines.append(
        "    # src/databricks/labs/community_connector/interface/supports_namespaces.py"
    )
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("")
    for line in namespaces_code.strip().split("\n"):
        if line.strip():
            merged_lines.append("    " + line)
        else:
            merged_lines.append("")
    merged_lines.append("")
    merged_lines.append("")

    # Section 3+: Source library files (in dependency order)
    section_num = 3
    for lib_file, _, lib_code in lib_imports_and_code:
        rel_path = lib_file.relative_to(PROJECT_ROOT / "src")
        merged_lines.append("    " + "#" * 56)
        merged_lines.append(f"    # src/{rel_path}")
        merged_lines.append("    " + "#" * 56)
        merged_lines.append("")
        for line in lib_code.strip().split("\n"):
            if line.strip():
                merged_lines.append("    " + line)
            else:
                merged_lines.append("")
        merged_lines.append("")
        merged_lines.append("")
        section_num += 1

    # Main source file: src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py code
    merged_lines.append("    " + "#" * 56)
    merged_lines.append(
        f"    # src/databricks/labs/community_connector/sources/{source_name}/{source_name}.py"
    )
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("")
    for line in source_code.strip().split("\n"):
        if line.strip():
            merged_lines.append("    " + line)
        else:
            merged_lines.append("")
    merged_lines.append("")
    merged_lines.append("")

    # Emit alias assignments from skipped internal imports that used ``as``.
    # Placed here so all inlined definitions are available.
    # Only emit an assignment if the alias is actually referenced elsewhere
    # in the merged code (avoids broken assignments for module-level
    # side-effect imports like ``from ...profiles import base_r4 as _base_r4``).
    if alias_assignments:
        merged_code_so_far = "\n".join(merged_lines)
        for assignment in alias_assignments:
            alias_name = assignment.split("=", 1)[0].strip()
            if re.search(rf"\b{re.escape(alias_name)}\b", merged_code_so_far):
                merged_lines.append(f"    {assignment}")
        if merged_lines[-1].strip():
            merged_lines.append("")
            merged_lines.append("")

    # Final section: Spark DataSource registration
    merged_lines.append("    " + "#" * 56)
    merged_lines.append(
        "    # src/databricks/labs/community_connector/sparkpds/lakeflow_datasource.py"
    )
    merged_lines.append("    " + "#" * 56)
    merged_lines.append("")
    for line in lakeflow_code.strip().split("\n"):
        if line.strip():
            merged_lines.append("    " + line)
        else:
            merged_lines.append("")
    merged_lines.append("")

    # Register the data source with Spark
    merged_lines.append("\n    spark.dataSource.register(LakeflowSource)")
    merged_lines.append("")

    merged_content = "\n".join(merged_lines)

    # Validate: check for internal imports that leaked into the merged output.
    # The deduplicate_imports step strips these from top-level imports, but if
    # a source file has non-import constructs (e.g. try/except) before an
    # internal import, extract_imports_and_code may misclassify it as code,
    # causing it to slip through. Fail early so the source file can be fixed.
    leaked_import_patterns = [
        "from databricks.labs.community_connector.",
        "import databricks.labs.community_connector.",
    ]
    allowed_import_patterns = [
        "from databricks.labs.community_connector.libs.simulated_source.",
    ]
    leaked = []
    for line_num, line in enumerate(merged_lines, 1):
        stripped = line.strip()
        if any(stripped.startswith(p) for p in leaked_import_patterns):
            if any(stripped.startswith(a) for a in allowed_import_patterns):
                continue
            leaked.append((line_num, stripped))
    if leaked:
        error_lines = "\n".join(f"  line {num}: {text}" for num, text in leaked)
        raise ValueError(
            f"Internal imports found in merged output for '{source_name}'.\n"
            f"These imports reference modules that are inlined in the merged file "
            f"and will cause ImportError at runtime:\n{error_lines}\n\n"
            f"Fix: move these imports to the top of the source file (before any "
            f"non-import statements like try/except blocks) so that the merge "
            f"script can properly detect and strip them."
        )

    # Write to output file
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w") as f:
        f.write(merged_content)
    print(f"\nMerged file written to: {output_path}", file=sys.stderr)

    return merged_content


def merge_all_sources() -> None:
    """Merge all available source connectors."""
    sources = get_all_sources()
    print(f"Regenerating {len(sources)} sources: {', '.join(sources)}", file=sys.stderr)
    print(
        "Output: src/databricks/labs/community_connector/sources/<source>/_generated_<source>_python_source.py",
        file=sys.stderr,
    )
    print("", file=sys.stderr)
    
    for source in sources:
        try:
            merge_files(source)
        except Exception as e:
            print(f"Error merging {source}: {e}", file=sys.stderr)
            sys.exit(1)
    
    print("", file=sys.stderr)
    print(f"✅ All {len(sources)} sources regenerated!", file=sys.stderr)


def main():
    """Main entry point for the script."""
    parser = argparse.ArgumentParser(
        description="Merge source files into a single deployable file.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Merge zendesk source (saves to src/databricks/labs/community_connector/sources/zendesk/_generated_zendesk_python_source.py)
  python tools/scripts/merge_python_source.py zendesk

  # Merge example source (saves to src/databricks/labs/community_connector/sources/example/_generated_example_python_source.py)
  python tools/scripts/merge_python_source.py example

  # Merge zendesk source and save to custom location
  python tools/scripts/merge_python_source.py zendesk -o output/zendesk_merged.py

  # Regenerate all sources
  python tools/scripts/merge_python_source.py all
        """,
    )

    parser.add_argument(
        "source_name", 
        help="Name of the source to merge (e.g., zendesk, example) or 'all' to regenerate all sources"
    )

    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        help="Output file path (default: src/databricks/labs/community_connector/sources/{source_name}/_generated_{source_name}_python_source.py). Not applicable when using 'all'.",
    )

    args = parser.parse_args()

    try:
        if args.source_name == "all":
            if args.output:
                print("Warning: --output is ignored when using 'all'", file=sys.stderr)
            merge_all_sources()
        else:
            merge_files(args.source_name, args.output)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

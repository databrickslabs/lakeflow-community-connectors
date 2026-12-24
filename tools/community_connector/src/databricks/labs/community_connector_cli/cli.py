"""
Command-line interface for the Community Connector tool.

This module provides the CLI commands for setting up and running
Databricks Lakeflow community connectors.

Configuration Precedence:
    CLI arguments → --config file → default_config.yaml → code defaults
"""
# pylint: disable=too-many-lines

import base64
import configparser
import dataclasses
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import traceback
import zipfile
from pathlib import Path
from typing import Optional, List, Set, Tuple

import click
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.pipelines import PipelineSpec, PipelinesEnvironment
from databricks.sdk.service.workspace import ImportFormat, Language

from databricks.labs.community_connector_cli.config import build_config, load_default_config
from databricks.labs.community_connector_cli.oauth_flow import (
    AUTH_TYPE_M2M,
    AUTH_TYPE_STATIC,
    AUTH_TYPE_U2M,
    AUTH_TYPE_U2M_PER_USER,
    AUTH_TYPE_CHOICES,
    AUTH_TYPE_OAUTH_FLOW_VALUE,
    AUTH_TYPE_REQUIRED_OPTIONS,
    OAUTH_OPTION_KEYS,
    run_u2m_authorization_code_flow,
)
from databricks.labs.community_connector_cli.managed_pipeline import (
    ManagedPipelineSpecError,
    augment_full_pipeline_body,
    build_bare_pipeline_body,
    is_full_pipeline_spec,
    validate_ingestion_definition,
)
from databricks.labs.community_connector_cli.pipeline_client import PipelineClient
from databricks.labs.community_connector_cli.pipeline_spec_validator import (
    PipelineSpecValidationError,
    validate_pipeline_spec,
)
from databricks.labs.community_connector_cli.repo_client import RepoClient
from databricks.labs.community_connector_cli.connector_spec import (
    ParsedConnectorSpec,
    convert_github_url_to_raw,
    load_connector_spec,
    parse_connector_spec,
    parse_connector_spec_legacy,
    merge_external_options_allowlist,
    validate_connection_options,
    validate_connection_options_legacy,
)


CONNECTION_TYPE = "COMMUNITY"

# Workspace location and file extension for saved community connector manifests.
COMMUNITY_CONNECTORS_DIR_NAME = ".community-connectors"
COMMUNITY_CONNECTOR_EXTENSION = ".connector.json"

# Filename-safe display names. The display name becomes the workspace filename
# verbatim, so this allowlist blocks path traversal and malformed writes.
_FILENAME_SAFE_DISPLAY_NAME_RE = re.compile(r"^[a-zA-Z0-9 _-]+$")


def _make_workspace_client() -> WorkspaceClient:
    """Construct a WorkspaceClient, forcing the DEFAULT profile when unset.

    The SDK already honors ``DATABRICKS_CONFIG_PROFILE`` directly. The only
    gap this helper fills is the case where that env var is *not* set and
    ``~/.databrickscfg`` holds multiple profiles pointing at the same
    workspace host — the SDK cannot auto-pick one, so we explicitly select
    ``DEFAULT`` to keep the CLI deterministic.

    We also defer to the SDK when ``DATABRICKS_HOST`` is set, because env-var
    auth (host + token) bypasses ``~/.databrickscfg`` entirely. Forcing
    ``profile="DEFAULT"`` in that case would push the SDK back into file
    loading and raise on users whose config has only named profiles.
    """
    if os.environ.get("DATABRICKS_CONFIG_PROFILE") or os.environ.get("DATABRICKS_HOST"):
        return WorkspaceClient()
    return WorkspaceClient(profile="DEFAULT")


# Re-export for backward compatibility with tests
_convert_github_url_to_raw = convert_github_url_to_raw
_parse_connector_spec = parse_connector_spec
_parse_connector_spec_legacy = parse_connector_spec_legacy
_merge_external_options_allowlist = merge_external_options_allowlist


def _find_local_source_path(source_name: str) -> Optional[Path]:
    """Find the local source directory for a connector."""
    candidates = []

    cli_parent = Path(__file__).parent
    candidates.append(
        cli_parent.parent.parent.parent.parent.parent.parent.parent
        / "src" / "databricks" / "labs" / "community_connector" / "sources" / source_name
    )

    candidates.append(
        Path.cwd()
        / "src" / "databricks" / "labs" / "community_connector" / "sources" / source_name
    )

    candidates.append(
        Path.cwd().parent.parent
        / "src" / "databricks" / "labs" / "community_connector" / "sources" / source_name
    )

    for candidate in candidates:
        if candidate.is_dir():
            return candidate.resolve()

    return None


def _upload_source_files(
    workspace_client, source_name: str, workspace_path: str, debug: bool
) -> None:
    """Upload local source files (*.py, README.md, connector_spec.yaml) to the workspace repo."""
    source_dir = _find_local_source_path(source_name)
    if source_dir is None:
        raise click.ClickException(
            f"Could not find local source directory for '{source_name}'. "
            "Ensure you are running from the repo root or the tools/community_connector directory."
        )

    target_dir = f"{workspace_path}/src/databricks/labs/community_connector/sources/{source_name}"
    click.echo(f"\nUploading source files from: {source_dir}")
    click.echo(f"  Target: {target_dir}")

    try:
        workspace_client.workspace.mkdirs(target_dir)
    except Exception as e:
        if "RESOURCE_ALREADY_EXISTS" not in str(e):
            raise click.ClickException(f"Failed to create workspace directory {target_dir}: {e}")

    files_to_upload = []
    for py_file in sorted(source_dir.glob("*.py")):
        files_to_upload.append(py_file)

    readme = source_dir / "README.md"
    if readme.exists():
        files_to_upload.append(readme)

    spec_file = source_dir / "connector_spec.yaml"
    if spec_file.exists():
        files_to_upload.append(spec_file)

    if not files_to_upload:
        click.echo("  ⚠️  No files found to upload")
        return

    for file_path in files_to_upload:
        dest_path = f"{target_dir}/{file_path.name}"
        content_bytes = file_path.read_bytes()
        content_base64 = base64.b64encode(content_bytes).decode("utf-8")

        workspace_client.workspace.import_(
            path=dest_path,
            content=content_base64,
            format=ImportFormat.AUTO,
            overwrite=True,
        )

        if debug:
            click.echo(f"    [DEBUG] Uploaded: {file_path.name} -> {dest_path}")

    click.echo(f"  ✓ Uploaded {len(files_to_upload)} files: "
               f"{', '.join(f.name for f in files_to_upload)}")


def _get_default_repo_raw_url() -> str:
    """Get the default repository raw URL from default_config.yaml."""
    config = load_default_config()
    repo_config = config.get("repo", {})
    repo_url = repo_config.get(
        "url", "https://github.com/databrickslabs/lakeflow-community-connectors"
    )
    branch = repo_config.get("branch", "master")

    return convert_github_url_to_raw(repo_url, branch)


def _load_connector_spec(source_name: str, spec_path: Optional[str] = None) -> Optional[dict]:
    """Load connector_spec.yaml for a source. CLI wrapper with warning output."""
    return load_connector_spec(
        source_name=source_name,
        spec_path=spec_path,
        get_default_repo_url=_get_default_repo_raw_url,
        cli_file_path=__file__,
        warn_callback=lambda msg: click.echo(f"⚠️  Warning: {msg}", err=True),
    )


def _get_constant_external_options_allowlist() -> str:
    """Get constant external options allowlist from default config."""
    config = load_default_config()
    connection_config = config.get("connection", {})
    return connection_config.get("external_options_allowlist", "")


def _validate_connection_options_with_spec(
    source_name: str,
    options_dict: dict,
    parsed_spec: ParsedConnectorSpec,
    additional_known_keys: Optional[Set[str]] = None,
    skip_required: Optional[Set[str]] = None,
) -> List[str]:
    """Validate connection options against spec. Returns list of error messages."""
    result = validate_connection_options(
        source_name,
        options_dict,
        parsed_spec,
        additional_known_keys=additional_known_keys,
        skip_required=skip_required,
    )

    # Print detected auth method
    if result.detected_auth_method:
        click.echo(f"  ✓ Detected auth method: {result.detected_auth_method}")

    # Print warnings
    for warning in result.warnings:
        click.echo(f"⚠️  Warning: {warning}", err=True)

    return result.errors


def _validate_connection_options(
    source_name: str, options_dict: dict, required_params: Set[str], optional_params: Set[str]
) -> List[str]:
    """Legacy validation function. Returns list of error messages."""
    result = validate_connection_options_legacy(
        source_name, options_dict, required_params, optional_params
    )

    # Print warnings
    for warning in result.warnings:
        click.echo(f"⚠️  Warning: {warning}", err=True)

    return result.errors


def _prepare_connection_options(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    source_name: str,
    options: str,
    spec_path: Optional[str],
    debug: bool,
    auth_type: Optional[str] = None,
    redirect_port: Optional[int] = None,
) -> dict:
    """Parse, validate, and enrich connection options. Raises ClickException on failure.

    ``auth_type`` may be ``None``; when omitted it is taken from the spec's
    ``oauth.flow`` (or ``static`` if the spec has no oauth block), so the user
    no longer has to pass ``--auth-type`` for connectors that declare their
    flow in the spec.

    For OAuth auth types:
      - Validates that ``--options`` plus the spec's oauth defaults provide the
        fixed set of OAuth fields required by the flow.
      - Sets ``community_oauth_flow`` so the connection resolves to the correct
        CONNECTION_COMMUNITY_OAUTH_* securable kind.
      - For ``u2m``, runs an in-process authorization-code + PKCE flow against
        a loopback redirect and injects ``authorization_code``,
        ``pkce_verifier``, and ``oauth_redirect_uri``.
    """
    # Parse options JSON
    try:
        options_dict = json.loads(options)
    except json.JSONDecodeError as e:
        raise click.ClickException(f"Invalid JSON for --options: {e}")

    if not isinstance(options_dict, dict):
        raise click.ClickException("--options must be a JSON object (key-value pairs)")

    # Get constant allowlist and load spec
    constant_allowlist = _get_constant_external_options_allowlist()
    connector_spec = _load_connector_spec(source_name, spec_path)
    parsed_spec = _parse_connector_spec(connector_spec) if connector_spec else None

    # Resolve the auth type: an explicit --auth-type wins; otherwise take the
    # spec's oauth.flow; otherwise static.
    auth_type = _resolve_auth_type(auth_type, parsed_spec)
    click.echo(f"Auth type: {auth_type}")

    # Merge OAuth defaults from the spec BEFORE auth-type validation, so the
    # required-field check sees the auto-populated values. User-supplied
    # values in --options win over spec defaults.
    flow_controls: dict = {}
    if parsed_spec and auth_type != AUTH_TYPE_STATIC and parsed_spec.oauth_defaults:
        conn_oauth, flow_controls = _resolve_oauth_block(parsed_spec.oauth_defaults)
        conn_oauth = _interpolate_oauth_placeholders(conn_oauth, options_dict)
        _apply_oauth_defaults(options_dict, conn_oauth)

    # Validate the connector-spec connection parameters BEFORE running any
    # browser flow, for every auth type. OAuth modes still enforce the
    # connector-specific required params (just like static mode); they only
    # exempt the keys the OAuth layer / UC supply — the OAuth fields
    # (client_id, endpoints, …) and the UC-injected runtime tokens — from the
    # required and unknown-parameter checks.
    if parsed_spec:
        _debug_print_spec(parsed_spec, constant_allowlist, debug)

        if auth_type == AUTH_TYPE_STATIC:
            errors = _validate_connection_options_with_spec(
                source_name, options_dict, parsed_spec
            )
        else:
            errors = _validate_connection_options_with_spec(
                source_name,
                options_dict,
                parsed_spec,
                additional_known_keys=OAUTH_OPTION_KEYS,
                skip_required=OAUTH_OPTION_KEYS | _RUNTIME_INJECTED_KEYS,
            )
        if errors:
            raise click.ClickException("\n".join(errors))

    _apply_auth_type(options_dict, auth_type, redirect_port, flow_controls)

    if parsed_spec:
        # Auto-add externalOptionsAllowList
        _add_external_options_allowlist(
            options_dict, parsed_spec.external_options_allowlist, constant_allowlist
        )
    else:
        click.echo(
            f"⚠️  Warning: Could not load connector spec for '{source_name}'. "
            "Skipping parameter validation.",
            err=True,
        )
        if "externalOptionsAllowList" not in options_dict and constant_allowlist:
            options_dict["externalOptionsAllowList"] = constant_allowlist
            click.echo(f"  ✓ Auto-added constant externalOptionsAllowList: {constant_allowlist}")

    options_dict["sourceName"] = source_name

    if debug:
        click.echo(f"[DEBUG] Options (with source_name): {options_dict}")

    return options_dict


# The connector-spec oauth block (PR #218 shape) uses human-friendly key
# names; the connection layer and run_u2m_authorization_code_flow expect the
# RFC 6749 names. Translate on the way in. Specs that already use the RFC
# names pass through unchanged (the aliased name wins only if present).
_OAUTH_SPEC_KEY_ALIASES = {
    "authorization_url": "authorization_endpoint",
    "token_url": "token_endpoint",
    "scopes": "oauth_scope",
}

# oauth-block keys that steer the local OAuth flow but are NOT stored as
# connection options (they describe how to obtain the grant, not the grant).
_OAUTH_FLOW_CONTROL_KEYS = frozenset({"flow", "pkce", "extra_auth_params"})

# Tokens UC mints/injects into the connector at query time — never supplied by
# the user at connection-creation time, so they are not required by the CLI
# even if a connector spec happens to list them as parameters.
_RUNTIME_INJECTED_KEYS = frozenset({"access_token", "refresh_token"})


def _flag_enabled(value, default: bool) -> bool:
    """Interpret an oauth-block boolean flag that may be a real bool or a string
    (spec parsing stringifies scalars, so ``pkce: false`` arrives as "False").
    Returns ``default`` when the value is absent."""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() not in ("false", "0", "no", "off", "")


def _resolve_oauth_block(oauth_defaults: dict) -> Tuple[dict, dict]:
    """Split the connector-spec oauth block into connection options and flow controls.

    Returns ``(connection_oauth_options, flow_controls)``:

    - ``connection_oauth_options`` uses RFC 6749 names (``authorization_endpoint``,
      ``token_endpoint``, ``oauth_scope``, …), ready to merge into the connection
      options the user submits.
    - ``flow_controls`` carries ``flow`` / ``pkce`` / ``extra_auth_params``, which
      steer the loopback U2M flow but are never stored on the connection.
    """
    conn_options: dict = {}
    flow_controls: dict = {}
    for key, value in oauth_defaults.items():
        if key in _OAUTH_FLOW_CONTROL_KEYS:
            flow_controls[key] = value
            continue
        conn_options[_OAUTH_SPEC_KEY_ALIASES.get(key, key)] = value
    return conn_options, flow_controls


_OAUTH_PLACEHOLDER_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*)\}")


def _interpolate_oauth_placeholders(conn_oauth: dict, options_dict: dict) -> dict:
    """Resolve ``{param}`` placeholders in resolved OAuth connection options.

    A connector spec may reference another connection parameter inside an OAuth
    value — most commonly a per-tenant token endpoint that depends on
    ``tenant_id``::

        token_url: https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token

    The referenced value is taken from the user-supplied ``--options``. A
    missing (or empty) referenced option is a hard error rather than leaving a
    literal ``{tenant_id}`` in the stored connection option.
    """
    resolved: dict = {}
    for key, value in conn_oauth.items():
        if not isinstance(value, str):
            resolved[key] = value
            continue
        names = _OAUTH_PLACEHOLDER_RE.findall(value)
        if not names:
            resolved[key] = value
            continue
        missing = [n for n in names if not options_dict.get(n)]
        if missing:
            raise click.ClickException(
                f"OAuth option '{key}' references connection parameter(s) "
                + ", ".join("{" + m + "}" for m in missing)
                + " which were not supplied. Provide them via --options."
            )
        resolved[key] = _OAUTH_PLACEHOLDER_RE.sub(
            lambda m: str(options_dict[m.group(1)]), value
        )
    return resolved


def _resolve_auth_type(explicit: Optional[str], parsed_spec) -> str:
    """Resolve the connection auth type.

    An explicit ``--auth-type`` wins. Otherwise fall back to the connector
    spec's ``oauth.flow`` (so specs that declare their flow don't need
    ``--auth-type`` on the command line), and finally to ``static`` for specs
    with no oauth block.
    """
    if explicit:
        resolved = explicit.lower()
    else:
        spec_flow = None
        if parsed_spec and parsed_spec.oauth_defaults:
            spec_flow = parsed_spec.oauth_defaults.get("flow")
        resolved = str(spec_flow).lower() if spec_flow else AUTH_TYPE_STATIC

    if resolved not in AUTH_TYPE_CHOICES:
        raise click.ClickException(
            f"Unknown auth type '{resolved}'. Expected one of: "
            f"{', '.join(AUTH_TYPE_CHOICES)}."
        )
    return resolved


def _apply_oauth_defaults(options_dict: dict, oauth_defaults: dict) -> None:
    """Fill in standard OAuth options from the connector spec, only when
    the user did not already supply a value for that key."""
    applied = []
    for key, value in oauth_defaults.items():
        if key not in options_dict and value:
            options_dict[key] = value
            applied.append(key)
    if applied:
        click.echo(
            "  ✓ Auto-populated OAuth defaults from connector spec: "
            f"{', '.join(sorted(applied))}"
        )


def _apply_auth_type(
    options_dict: dict,
    auth_type: str,
    redirect_port: Optional[int],
    flow_controls: Optional[dict] = None,
) -> None:
    """Validate auth-type-specific required options and stamp the flow value.

    For ``u2m`` this also runs the loopback authorization-code flow and writes
    the resulting code / verifier / redirect URI back into ``options_dict``.
    ``flow_controls`` carries spec-supplied ``extra_auth_params`` folded into
    the authorization request (e.g. ``access_type=offline`` so the provider
    returns a refreshable grant).
    """
    if auth_type == AUTH_TYPE_STATIC:
        # Static credentials: user-supplied option set is arbitrary; the
        # connection layer treats this as the plain CONNECTION_COMMUNITY kind
        # (no community_oauth_flow). Forbid the user from sneaking the
        # discriminator in alongside --auth-type=static so the resolved kind
        # is unambiguous.
        if "community_oauth_flow" in options_dict:
            raise click.ClickException(
                "--options must not contain 'community_oauth_flow' when "
                "--auth-type is 'static'. Re-run with --auth-type set to the "
                "matching OAuth mode instead."
            )
        return

    required = AUTH_TYPE_REQUIRED_OPTIONS[auth_type]
    missing = [k for k in required if not options_dict.get(k)]
    if missing:
        raise click.ClickException(
            f"--auth-type={auth_type} requires these connection options: "
            f"{', '.join(required)}. Missing: {', '.join(missing)}."
        )

    options_dict["community_oauth_flow"] = AUTH_TYPE_OAUTH_FLOW_VALUE[auth_type]

    if auth_type == AUTH_TYPE_U2M:
        controls = flow_controls or {}
        extra_auth_params = controls.get("extra_auth_params")
        use_pkce = _flag_enabled(controls.get("pkce"), default=True)
        click.echo(
            "Running OAuth 2.0 authorization-code flow"
            f"{' (PKCE)' if use_pkce else ''} ..."
        )
        code, verifier, redirect_uri = run_u2m_authorization_code_flow(
            client_id=options_dict["client_id"],
            authorization_endpoint=options_dict["authorization_endpoint"],
            scope=options_dict.get("oauth_scope"),
            redirect_port=redirect_port,
            extra_auth_params=extra_auth_params,
            use_pkce=use_pkce,
            echo=lambda msg: click.echo(msg),
        )
        options_dict["authorization_code"] = code
        options_dict["oauth_redirect_uri"] = redirect_uri
        # Only store a verifier when PKCE was actually used.
        if verifier:
            options_dict["pkce_verifier"] = verifier
        click.echo("  ✓ Captured authorization code from loopback redirect.")


def _debug_print_spec(
    parsed_spec: ParsedConnectorSpec, constant_allowlist: str, debug: bool
) -> None:
    """Print debug information about the connector spec."""
    if not debug:
        return
    if parsed_spec.has_auth_methods():
        click.echo(f"[DEBUG] Auth methods: {[m.name for m in parsed_spec.auth_methods]}")
        click.echo(f"[DEBUG] Common required: {parsed_spec.common_required_params}")
        click.echo(f"[DEBUG] Common optional: {parsed_spec.common_optional_params}")
    else:
        click.echo(f"[DEBUG] Required params: {parsed_spec.required_params}")
        click.echo(f"[DEBUG] Optional params: {parsed_spec.optional_params}")
    click.echo(f"[DEBUG] Source allowlist: {parsed_spec.external_options_allowlist}")
    click.echo(f"[DEBUG] Constant allowlist: {constant_allowlist}")


def _add_external_options_allowlist(
    options_dict: dict, source_allowlist: str, constant_allowlist: str
) -> None:
    """Add external options allowlist to options if not already present."""
    if "externalOptionsAllowList" not in options_dict:
        merged_allowlist = _merge_external_options_allowlist(source_allowlist, constant_allowlist)
        options_dict["externalOptionsAllowList"] = merged_allowlist
        if merged_allowlist:
            click.echo(f"  ✓ Auto-added externalOptionsAllowList: {merged_allowlist}")
        else:
            click.echo("  ✓ Set externalOptionsAllowList to empty (no table-specific options)")


def _handle_api_error(e: Exception, operation: str, debug: bool) -> None:
    """Handle API errors with detailed output."""
    error_msg = str(e)
    if hasattr(e, "message"):
        error_msg = e.message
    if hasattr(e, "error_code"):
        error_msg = f"[{e.error_code}] {error_msg}"
    if debug:
        click.echo(f"\n[DEBUG] Full exception: {traceback.format_exc()}", err=True)
    raise click.ClickException(f"Failed to {operation} connection: {error_msg}")


class OrderedGroup(click.Group):  # pylint: disable=too-few-public-methods
    """Custom Click group that preserves command order as defined in code."""

    def list_commands(self, ctx):
        """Return commands in the order they were added, not alphabetically."""
        return list(self.commands.keys())


def _parse_pipeline_spec(spec_input: str, validate: bool = True) -> dict:
    """Parse pipeline spec from JSON string or YAML/JSON file."""
    # Check if it's a file path
    if spec_input.endswith(('.yaml', '.yml', '.json')):
        try:
            with open(spec_input, 'r') as f:
                if spec_input.endswith('.json'):
                    spec = json.load(f)
                else:
                    spec = yaml.safe_load(f)
        except FileNotFoundError:
            raise click.ClickException(f"Pipeline spec file not found: {spec_input}")
        except Exception as e:
            raise click.ClickException(f"Failed to parse pipeline spec file: {e}")
    else:
        # Try to parse as JSON string
        try:
            spec = json.loads(spec_input)
        except json.JSONDecodeError as e:
            raise click.ClickException(f"Invalid JSON for --pipeline-spec: {e}")

    if not isinstance(spec, dict):
        raise click.ClickException("Pipeline spec must be a JSON/YAML object")

    # Validate the spec (connection_name is always required in spec)
    if validate:
        try:
            warnings = validate_pipeline_spec(spec)
            for warning in warnings:
                click.echo(f"⚠️  Warning: {warning}", err=True)
        except PipelineSpecValidationError as e:
            raise click.ClickException(str(e))

    return spec


def _find_pipeline_by_name(workspace_client, pipeline_name: str) -> str:
    """Find a pipeline by name and return its ID."""
    filter_str = f"name LIKE '{pipeline_name}'"
    pipelines = list(workspace_client.pipelines.list_pipelines(filter=filter_str))

    if not pipelines:
        raise click.ClickException(f"Pipeline '{pipeline_name}' not found")

    if len(pipelines) > 1:
        click.echo(
            f"Warning: Found {len(pipelines)} pipelines matching "
            f"'{pipeline_name}', using first match"
        )

    return pipelines[0].pipeline_id


def _load_ingest_template(template_name: str = "ingest_template.py") -> str:
    """Load an ingest template from bundled templates."""
    template_path = Path(__file__).parent / "templates" / template_name
    with open(template_path, "r") as f:
        return f.read()


def _create_workspace_file(workspace_client, path: str, content: str) -> None:
    """Create a file in the Databricks workspace."""
    # Import the file to workspace using base64 encoding
    content_bytes = content.encode("utf-8")
    content_base64 = base64.b64encode(content_bytes).decode("utf-8")

    workspace_client.workspace.import_(
        path=path,
        content=content_base64,
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )


def _delete_workspace_files(
    workspace_client, base_path: str, files: list, debug: bool = False
) -> None:
    """
    Delete files from the Databricks workspace.

    Args:
        workspace_client: The WorkspaceClient instance.
        base_path: Base workspace path (repo root).
        files: List of file names to delete.
        debug: Whether to print debug output.
    """
    for file_name in files:
        file_path = f"{base_path}/{file_name}"
        try:
            workspace_client.workspace.delete(path=file_path)
            if debug:
                click.echo(f"    [DEBUG] Deleted: {file_path}")
        except Exception as e:
            # RESOURCE_DOES_NOT_EXIST is fine - file doesn't exist
            if "RESOURCE_DOES_NOT_EXIST" in str(e) or "does not exist" in str(e).lower():
                if debug:
                    click.echo(f"    [DEBUG] File not found (skipped): {file_path}")
            else:
                # Log warning but don't fail the process
                click.echo(f"    Warning: Could not delete {file_path}: {e}")


def _replace_placeholder_in_value(value, placeholder: str, replacement: str):
    """
    Recursively replace a placeholder in a value (dict, list, or string).

    Args:
        value: Value to process (dict, list, or string).
        placeholder: Placeholder string to replace (e.g., "{WORKSPACE_PATH}").
        replacement: Replacement string.

    Returns:
        Value with placeholder replaced.
    """
    if isinstance(value, dict):
        return {
            k: _replace_placeholder_in_value(v, placeholder, replacement) for k, v in value.items()
        }
    elif isinstance(value, list):
        return [_replace_placeholder_in_value(item, placeholder, replacement) for item in value]
    elif isinstance(value, str):
        return value.replace(placeholder, replacement)
    else:
        return value


def _resolve_workspace_paths(
    workspace_path: str, repo_config, pipeline_config, current_user_name: str
):
    """
    Resolve placeholders in workspace paths and config objects.

    Args:
        workspace_path: The workspace path with potential {CURRENT_USER} placeholder.
        repo_config: The repo configuration object.
        pipeline_config: The pipeline configuration object.
        current_user_name: The current user's name.

    Returns:
        Resolved workspace_path string.
    """
    # Replace {CURRENT_USER} in workspace_path
    if workspace_path and "{CURRENT_USER}" in workspace_path:
        workspace_path = workspace_path.replace("{CURRENT_USER}", current_user_name)

    # Replace {WORKSPACE_PATH} in repo.path
    if repo_config.path:
        repo_config.path = repo_config.path.replace("{WORKSPACE_PATH}", workspace_path)

    # Replace {WORKSPACE_PATH} in pipeline.root_path
    if pipeline_config.root_path:
        pipeline_config.root_path = pipeline_config.root_path.replace(
            "{WORKSPACE_PATH}", workspace_path
        )

    # Replace {WORKSPACE_PATH} in libraries
    if pipeline_config.libraries:
        pipeline_config.libraries = _replace_placeholder_in_value(
            pipeline_config.libraries, "{WORKSPACE_PATH}", workspace_path
        )

    return workspace_path


def _ensure_parent_directory(workspace_client, workspace_path: str) -> None:
    """
    Ensure the parent workspace directory exists.

    Args:
        workspace_client: The WorkspaceClient instance.
        workspace_path: The full workspace path.

    Raises:
        click.ClickException: If directory creation fails.
    """
    parent_path = "/".join(workspace_path.rstrip("/").split("/")[:-1])
    if parent_path:
        click.echo(f"\nEnsuring workspace directory exists: {parent_path}")
        try:
            workspace_client.workspace.mkdirs(parent_path)
            click.echo("  ✓ Directory ready")
        except Exception as e:
            if "RESOURCE_ALREADY_EXISTS" in str(e):
                click.echo("  ✓ Directory already exists")
            else:
                raise click.ClickException(f"Failed to create workspace directory: {e}")


def _update_pipeline_from_spec(workspace_client, pipeline_id: str, spec) -> None:
    """Call pipelines.update passing all spec attributes as SDK objects."""
    kwargs = {}
    for f in dataclasses.fields(PipelineSpec):
        if f.name == "id":
            continue
        value = getattr(spec, f.name, None)
        if value is not None:
            kwargs[f.name] = value
    workspace_client.pipelines.update(pipeline_id=pipeline_id, **kwargs)


def _ensure_package_volume(
    workspace_client, catalog: str, schema: str, debug: bool
) -> str:
    """
    Ensure the managed volume for packages exists and return the packages directory path.

    Creates a managed volume 'community_connector' in the given catalog/schema
    if it doesn't already exist.
    """
    volume_name = "community_connector"

    try:
        workspace_client.volumes.read(f"{catalog}.{schema}.{volume_name}")
        if debug:
            click.echo(f"[DEBUG] Volume '{catalog}.{schema}.{volume_name}' already exists")
    except Exception:
        click.echo(f"  Creating volume '{catalog}.{schema}.{volume_name}'...")
        try:
            workspace_client.volumes.create(
                catalog_name=catalog,
                schema_name=schema,
                name=volume_name,
                volume_type=VolumeType.MANAGED,
            )
            click.echo("  ✓ Volume created")
        except Exception as e:
            if "ALREADY_EXISTS" in str(e):
                if debug:
                    click.echo(f"[DEBUG] Volume already exists (race condition): {e}")
            else:
                raise click.ClickException(f"Failed to create volume: {e}")

    return f"/Volumes/{catalog}/{schema}/{volume_name}/packages"


def _upload_package(
    workspace_client, package_path: str, catalog: str, schema: str, debug: bool
) -> str:
    """
    Upload a local wheel package to a UC Volume using the Files API.

    Returns the full path of the uploaded file for use in pipeline dependencies.
    """
    packages_dir = _ensure_package_volume(workspace_client, catalog, schema, debug)
    wheel_name = Path(package_path).name
    dest_path = f"{packages_dir}/{wheel_name}"

    click.echo(f"  Uploading package to: {dest_path}")
    try:
        with open(package_path, "rb") as f:
            workspace_client.files.upload(dest_path, f, overwrite=True)
        click.echo("  ✓ Package uploaded successfully")
        return dest_path
    except Exception as e:
        raise click.ClickException(f"Failed to upload package: {e}")


def _upload_packages(
    workspace_client, package_paths: tuple, catalog: str, schema: str, debug: bool
) -> List[str]:
    """
    Upload multiple local wheel packages to a UC Volume.

    Returns list of full paths of uploaded files for use in pipeline dependencies.
    """
    _ensure_package_volume(workspace_client, catalog, schema, debug)
    dest_paths = []
    for package_path in package_paths:
        dest_path = _upload_package(workspace_client, package_path, catalog, schema, debug)
        dest_paths.append(dest_path)
    return dest_paths


def _update_pipeline_with_packages(
    workspace_client, pipeline_id: str, dest_paths: List[str]
) -> None:
    """Fetch pipeline spec, set package dependencies, and update the pipeline."""
    pipeline_info = workspace_client.pipelines.get(pipeline_id)
    spec = pipeline_info.spec
    if not spec.environment:
        spec.environment = PipelinesEnvironment()
    spec.environment.dependencies = dest_paths
    _update_pipeline_from_spec(workspace_client, pipeline_id, spec)


def _setup_workspace_for_packages(workspace_client, workspace_path: str) -> None:
    """Create workspace directory structure for package-based deployment (no repo clone)."""
    click.echo("\nStep 1: Creating workspace directory...")
    src_path = f"{workspace_path}/src"
    try:
        workspace_client.workspace.mkdirs(src_path)
        click.echo(f"  ✓ Directory created: {src_path}")
    except Exception as e:
        if "RESOURCE_ALREADY_EXISTS" in str(e):
            click.echo(f"  ✓ Directory already exists: {src_path}")
        else:
            raise click.ClickException(f"Failed to create workspace directory: {e}")


def _resolve_package_catalog_schema(
    workspace_client, pipeline_id: str, pipeline_config, debug: bool
) -> tuple:
    """Resolve catalog and schema for package upload, fetching from pipeline if needed."""
    pkg_catalog = pipeline_config.catalog
    pkg_schema = pipeline_config.schema
    if not pkg_catalog or not pkg_schema:
        click.echo("\nFetching pipeline spec for catalog/schema...")
        pipeline_info = workspace_client.pipelines.get(pipeline_id)
        spec = pipeline_info.spec
        pkg_catalog = pkg_catalog or spec.catalog
        pkg_schema = pkg_schema or spec.schema
        if debug:
            click.echo(f"[DEBUG] Resolved catalog={pkg_catalog}, schema={pkg_schema}")

    if not pkg_catalog or not pkg_schema:
        raise click.ClickException(
            "Cannot upload packages: catalog and schema are required. "
            "Provide --catalog and --schema, or ensure the pipeline service assigns them."
        )
    return pkg_catalog, pkg_schema


# ---- Helpers for the standalone `upload` command -----------------------------

_VOLUME_PATH_RE = re.compile(r"^/Volumes/([^/]+)/([^/]+)/([^/]+)(?:/(.*))?$")


def _parse_volume_path(volume_path: str) -> Tuple[str, str, str, str]:
    """Parse a UC Volume path into (catalog, schema, volume, subpath).

    Accepts ``/Volumes/<catalog>/<schema>/<volume>`` with or without a trailing
    subpath. The subpath is normalized: empty string when the path points at
    the volume root, with no leading or trailing slash.
    """
    cleaned = volume_path.rstrip("/")
    match = _VOLUME_PATH_RE.match(cleaned)
    if not match:
        raise click.ClickException(
            f"Invalid volume path '{volume_path}'. "
            "Expected /Volumes/<catalog>/<schema>/<volume>[/<subdir>...]."
        )
    catalog, schema, volume, subpath = match.groups()
    return catalog, schema, volume, (subpath or "")


def _ensure_volume_directory(workspace_client, volume_path: str, debug: bool) -> str:
    """Ensure the UC Volume and any subdirectory in ``volume_path`` exist.

    Creates the volume (MANAGED) if missing, then creates the nested
    subdirectory tree via the Files API. Returns the normalized destination
    path (no trailing slash) ready for an upload.
    """
    catalog, schema, volume, subpath = _parse_volume_path(volume_path)
    volume_fqn = f"{catalog}.{schema}.{volume}"

    try:
        workspace_client.volumes.read(volume_fqn)
        if debug:
            click.echo(f"[DEBUG] Volume '{volume_fqn}' already exists")
    except Exception:
        click.echo(f"  Creating volume '{volume_fqn}'...")
        try:
            workspace_client.volumes.create(
                catalog_name=catalog,
                schema_name=schema,
                name=volume,
                volume_type=VolumeType.MANAGED,
            )
            click.echo("  ✓ Volume created")
        except Exception as e:
            if "ALREADY_EXISTS" in str(e):
                if debug:
                    click.echo(f"[DEBUG] Volume already exists (race condition): {e}")
            else:
                raise click.ClickException(f"Failed to create volume: {e}")

    dest_dir = f"/Volumes/{catalog}/{schema}/{volume}"
    if subpath:
        dest_dir = f"{dest_dir}/{subpath}"
        try:
            workspace_client.files.create_directory(dest_dir)
            if debug:
                click.echo(f"[DEBUG] Ensured directory: {dest_dir}")
        except Exception as e:
            # SDKs differ: some return success on existing dirs, some raise.
            if "ALREADY_EXISTS" in str(e) or "exists" in str(e).lower():
                if debug:
                    click.echo(f"[DEBUG] Directory already exists: {dest_dir}")
            else:
                raise click.ClickException(
                    f"Failed to create directory '{dest_dir}': {e}"
                )

    return dest_dir


def _check_build_module_available() -> None:
    """Verify the ``build`` PEP 517 frontend is importable.

    Raises a ClickException with a clear install hint if it is missing. We do
    not declare ``build`` as a CLI dependency to keep the runtime install
    light, so users opt in by installing it themselves.
    """
    result = subprocess.run(
        [sys.executable, "-c", "import build"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise click.ClickException(
            "`build` is not installed in this environment, but is required "
            "to build connector wheels.\n\n"
            "Install it with:\n"
            "    pip install build\n\n"
            "Then re-run the upload command."
        )


def _build_connector_wheel(source_dir: Path, outdir: Path, debug: bool) -> Path:
    """Build the connector wheel at ``source_dir`` into ``outdir``.

    Shells out to ``python -m build`` so the actual setuptools build runs in a
    PEP 517 isolated environment. Returns the path to the built ``.whl``.
    """
    _check_build_module_available()

    if not (source_dir / "pyproject.toml").is_file():
        raise click.ClickException(
            f"No pyproject.toml found at {source_dir}. "
            "Each connector source directory must have its own pyproject.toml."
        )

    click.echo(f"  Building wheel from: {source_dir}")
    cmd = [sys.executable, "-m", "build", "--wheel", str(source_dir), "--outdir", str(outdir)]
    if debug:
        click.echo(f"[DEBUG] Running: {' '.join(cmd)}")

    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        if debug:
            click.echo(result.stdout)
            click.echo(result.stderr)
        # Surface the last few lines of stderr to give users a useful hint
        # without dumping the entire build log.
        tail = "\n".join(result.stderr.strip().splitlines()[-10:])
        raise click.ClickException(f"`python -m build` failed:\n{tail}")

    wheels = sorted(outdir.glob("*.whl"))
    if not wheels:
        raise click.ClickException(
            f"Build succeeded but no wheel was produced in {outdir}."
        )
    if len(wheels) > 1:
        # Take the newest by mtime; warn so the user knows.
        click.echo(
            f"  ⚠️  Multiple wheels found in {outdir}; using {wheels[-1].name}"
        )
    click.echo(f"  ✓ Built wheel: {wheels[-1].name}")
    return wheels[-1]


# Must match ``ENTRY_POINT_GROUP`` in
# ``databricks.labs.community_connector.sparkpds.registry`` (this CLI does not import it).
ENTRY_POINT_GROUP = "lakeflow.connectors"


def _wheel_declares_entry_point(zf: zipfile.ZipFile, source_name: str) -> bool:
    """True if the wheel registers ``source_name`` in the ``ENTRY_POINT_GROUP`` group."""
    for name in zf.namelist():
        if name.count("/") != 1 or not name.endswith(".dist-info/entry_points.txt"):
            continue
        parser = configparser.ConfigParser(delimiters=("=",), interpolation=None, strict=False)
        parser.optionxform = str
        try:
            parser.read_string(zf.read(name).decode("utf-8"))
        except (configparser.Error, UnicodeDecodeError):
            continue
        if parser.has_option(ENTRY_POINT_GROUP, source_name):
            return True
    return False


def _validate_wheel_layout(wheel_path: Path, source_name: str) -> None:
    """The wheel must ship ``sources/<source_name>/`` or a ``lakeflow.connectors`` entry point."""
    expected_prefix = f"databricks/labs/community_connector/sources/{source_name}/"
    try:
        with zipfile.ZipFile(wheel_path) as zf:
            names = zf.namelist()
            has_entry_point = _wheel_declares_entry_point(zf, source_name)
    except zipfile.BadZipFile as e:
        raise click.ClickException(f"Built artifact {wheel_path} is not a valid wheel: {e}")

    if has_entry_point or any(name.startswith(expected_prefix) for name in names):
        return
    raise click.ClickException(
        f"Wheel {wheel_path.name} does not contain '{expected_prefix}' and does not "
        f"declare a '{source_name}' entry point in the 'lakeflow.connectors' group. "
        "Check the connector's pyproject.toml ([tool.setuptools.packages] or "
        "[project.entry-points.\"lakeflow.connectors\"])."
    )


def _validate_framework_wheel(wheel_path: Path) -> None:
    """Sanity check: the framework wheel must ship the interface package.

    The connector wheel declares ``lakeflow-community-connectors>=0.1.0`` as a
    runtime dep, so the framework wheel must satisfy that import path on the
    cluster.
    """
    expected_prefix = "databricks/labs/community_connector/interface/"
    try:
        with zipfile.ZipFile(wheel_path) as zf:
            names = zf.namelist()
    except zipfile.BadZipFile as e:
        raise click.ClickException(f"Built artifact {wheel_path} is not a valid wheel: {e}")

    if not any(name.startswith(expected_prefix) for name in names):
        raise click.ClickException(
            f"Framework wheel {wheel_path.name} does not contain "
            f"'{expected_prefix}'. Check the root pyproject.toml."
        )

    _warn_if_framework_wheel_too_old(wheel_path)


_MIN_ENTRY_POINT_FRAMEWORK = (0, 3, 0)


def _framework_wheel_version(wheel_path: Path) -> Optional[tuple]:
    """Return the ``(major, minor, patch)`` version in the wheel's filename, if parseable."""
    match = re.match(r"^[^-]+-(\d+)\.(\d+)\.(\d+)", wheel_path.name)
    return tuple(int(g) for g in match.groups()) if match else None


def _warn_if_framework_wheel_too_old(wheel_path: Path) -> None:
    """Entry-point connectors are only discovered by framework >= 0.3.0."""
    version = _framework_wheel_version(wheel_path)
    if version is not None and version < _MIN_ENTRY_POINT_FRAMEWORK:
        minimum = ".".join(map(str, _MIN_ENTRY_POINT_FRAMEWORK))
        click.echo(
            f"  ⚠️  Framework wheel {wheel_path.name} is older than {minimum}. It cannot "
            f"discover connectors declared as '{ENTRY_POINT_GROUP}' entry points, so such a "
            "connector wheel will fail at pipeline run time."
        )


def _find_repo_root(start: Path) -> Optional[Path]:
    """Walk up from ``start`` looking for the framework's repo root.

    The repo root is identified by a ``pyproject.toml`` whose ``[project]``
    name is ``lakeflow-community-connectors`` (the framework package, not a
    connector). Returns None if no such directory is found.
    """
    for candidate in [start, *start.parents]:
        pyproject = candidate / "pyproject.toml"
        if not pyproject.is_file():
            continue
        try:
            content = pyproject.read_text(encoding="utf-8")
        except OSError:
            continue
        # Cheap check: the framework root's [project] block is the only one
        # whose name is exactly ``lakeflow-community-connectors`` (connectors
        # are named ``lakeflow-community-connectors-<source>``).
        if re.search(r'^\s*name\s*=\s*"lakeflow-community-connectors"\s*$',
                     content, re.MULTILINE):
            return candidate.resolve()
    return None


def _upload_wheel(workspace_client, wheel: Path, dest_dir: str) -> str:
    """Upload a single wheel to ``dest_dir`` and return the destination path."""
    dest_path = f"{dest_dir}/{wheel.name}"
    click.echo(f"  Uploading {wheel.name} → {dest_path}")
    try:
        with open(wheel, "rb") as f:
            workspace_client.files.upload(dest_path, f, overwrite=True)
    except Exception as e:
        raise click.ClickException(f"Failed to upload {wheel.name}: {e}")
    click.echo("  ✓ Uploaded")
    return dest_path


_PACKAGE_HINT = (
    "Run from the repo root. For a connector outside this repo, "
    "pass pre-built connector and framework wheels with --package."
)
_SOURCE_DIR_HINT = (
    "Run from the repo root, or pass --source-dir pointing at the connector's source directory."
)


def _resolve_source_dir(
    source_name: str, source_dir: Optional[str], hint: str = _PACKAGE_HINT,
) -> Path:
    """Pick the connector source dir from --source-dir or the conventional layout.

    ``hint`` tells the user what the calling command accepts instead.
    """
    if source_dir:
        return Path(source_dir).resolve()
    src = _find_local_source_path(source_name)
    if src is None:
        raise click.ClickException(
            f"Could not find source directory for '{source_name}'. {hint}"
        )
    return src


def _resolve_repo_root_for_upload(
    src: Path, skip_framework: bool, framework_wheel_path: Optional[str],
) -> Optional[Path]:
    """Locate the framework repo root, or return None if we won't build it.

    Only resolves when we actually intend to build the framework wheel — if
    the user supplied --framework-wheel or --skip-framework, no lookup needed.
    """
    if skip_framework or framework_wheel_path:
        return None
    repo_root = _find_repo_root(src)
    if repo_root is None:
        raise click.ClickException(
            "Could not find the framework repo root (a pyproject.toml with "
            "name = \"lakeflow-community-connectors\"). Pass --framework-wheel, "
            "or use --skip-framework if the framework is already on the volume."
        )
    return repo_root


def _prepare_upload_wheels(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    source_name: str,
    src: Path,
    repo_root: Optional[Path],
    wheel_path: Optional[str],
    framework_wheel_path: Optional[str],
    skip_framework: bool,
    build_dir: Path,
    debug: bool,
) -> List[Tuple[Path, str, bool]]:
    """Build or accept pre-built wheels; return (path, kind, was_built) list.

    Framework wheel comes first so pip resolves the connector's framework
    dep locally when both are installed in order.
    """
    click.echo("\nStep 2: Preparing wheels...")
    wheels: List[Tuple[Path, str, bool]] = []

    if not skip_framework:
        if framework_wheel_path:
            fw = Path(framework_wheel_path).resolve()
            click.echo(f"  Using pre-built framework wheel: {fw.name}")
            wheels.append((fw, "framework", False))
        else:
            assert repo_root is not None
            click.echo(f"  Building framework wheel from: {repo_root}")
            fw = _build_connector_wheel(repo_root, build_dir, debug)
            wheels.append((fw, "framework", True))
        _validate_framework_wheel(wheels[-1][0])

    if wheel_path:
        conn = Path(wheel_path).resolve()
        click.echo(f"  Using pre-built connector wheel: {conn.name}")
        wheels.append((conn, "connector", False))
    else:
        click.echo(f"  Building connector wheel from: {src}")
        conn = _build_connector_wheel(src, build_dir, debug)
        wheels.append((conn, "connector", True))
    _validate_wheel_layout(wheels[-1][0], source_name)

    return wheels


def _retain_built_wheels(
    wheels: List[Tuple[Path, str, bool]], keep_wheel_dir: str,
) -> None:
    """Copy wheels we built in this run (not user-supplied ones) to a local dir."""
    keep = Path(keep_wheel_dir)
    keep.mkdir(parents=True, exist_ok=True)
    for wheel, _kind, was_built in wheels:
        if was_built:
            kept = keep / wheel.name
            shutil.copy2(wheel, kept)
            click.echo(f"  ✓ Wheel retained at: {kept}")


def _echo_upload_summary(dest_paths: List[str]) -> None:
    """Print the final list of uploaded wheel paths."""
    click.echo(f"\n{'=' * 60}")
    click.echo("Uploaded:")
    for path in dest_paths:
        click.echo(f"  - {path}")
    click.echo(f"{'=' * 60}")
    click.echo(
        "\nReference both paths in your pipeline's "
        "`environment.dependencies` to install on the cluster."
    )


# ---- end upload helpers ------------------------------------------------------


def _upload_packages_and_update_pipeline(
    workspace_client, pipeline_id: str, package_paths: tuple,
    pipeline_config, debug: bool,
) -> None:
    """Upload packages and update pipeline dependencies."""
    pkg_catalog, pkg_schema = _resolve_package_catalog_schema(
        workspace_client, pipeline_id, pipeline_config, debug
    )
    dest_paths = _upload_packages(
        workspace_client, package_paths, pkg_catalog, pkg_schema, debug
    )
    click.echo("\nUpdating pipeline dependencies...")
    _update_pipeline_with_packages(workspace_client, pipeline_id, dest_paths)
    click.echo("  ✓ Pipeline dependencies updated")


def _print_pipeline_url(workspace_client, pipeline_id: str) -> None:
    """Print the pipeline URL and ID."""
    workspace_host = workspace_client.config.host
    if workspace_host and workspace_host.endswith("/"):
        workspace_host = workspace_host[:-1]
    pipeline_url = f"{workspace_host}/pipelines/{pipeline_id}"

    click.echo(f"\n{'=' * 60}")
    click.echo(f"Pipeline URL: {pipeline_url}")
    click.echo(f"Pipeline ID:  {pipeline_id}")
    click.echo(f"{'=' * 60}")


def _create_repo_and_cleanup(workspace_client, repo_config, debug: bool) -> str:
    """
    Create the repo and clean up excluded files.

    Args:
        workspace_client: The WorkspaceClient instance.
        repo_config: The repo configuration object.
        debug: Whether to print debug output.

    Returns:
        The repo workspace path.

    Raises:
        click.ClickException: If repo creation fails.
    """
    click.echo("\nStep 1: Creating repo...")
    repo_client = RepoClient(workspace_client)

    try:
        repo_info = repo_client.create(repo_config)
        repo_workspace_path = repo_client.get_repo_path(repo_info)

        if not repo_workspace_path:
            repo_workspace_path = repo_config.path
            click.echo(f"  ✓ Repo created (using configured path: {repo_workspace_path})")
        else:
            click.echo(f"  ✓ Repo created at: {repo_workspace_path}")

        if debug:
            click.echo(f"  [DEBUG] Repo ID: {repo_info.id if repo_info else 'N/A'}")
    except Exception as e:
        raise click.ClickException(f"Failed to create repo: {e}")

    # TODO: Uncomment this when we have a way to delete the files
    # It is currently not needed because we set the root dir for the pipline as
    # repo_root/src.
    # Clean up excluded root files (cone mode includes all root files)
    # if repo_config.exclude_root_files:
    #     click.echo("\n  Cleaning up excluded root files...")
    #     _delete_workspace_files(
    #         workspace_client,
    #         repo_workspace_path,
    #         repo_config.exclude_root_files,
    #         debug=debug,
    #     )
    #     click.echo(f"  ✓ Cleaned up {len(repo_config.exclude_root_files)} excluded files")

    return repo_workspace_path


# pylint: disable=too-many-arguments,too-many-positional-arguments
def _create_ingest_file(
    workspace_client,
    workspace_path: str,
    source_name: str,
    connection_name: Optional[str],
    pipeline_spec_input: Optional[str],
    debug: bool,
) -> None:
    """
    Create the ingest.py file in the workspace.

    Args:
        workspace_client: The WorkspaceClient instance.
        workspace_path: The workspace path where ingest.py will be created.
        source_name: The connector source name.
        connection_name: The connection name (optional if pipeline_spec_input provided).
        pipeline_spec_input: The pipeline spec input (optional).
        debug: Whether to print debug output.

    Raises:
        click.ClickException: If file creation fails.
    """
    click.echo("\nStep 2: Creating ingest.py...")
    ingest_path = f"{workspace_path}/src/ingest.py"
    try:
        if pipeline_spec_input:
            pipeline_spec = _parse_pipeline_spec(pipeline_spec_input)
            if connection_name:
                pipeline_spec["connection_name"] = connection_name

            if debug:
                click.echo(f"  [DEBUG] Using provided pipeline spec: {pipeline_spec}")

            ingest_content = _load_ingest_template("ingest_template_base.py")
            ingest_content = ingest_content.replace("{SOURCE_NAME}", source_name)
            spec_json = json.dumps(pipeline_spec, indent=4)
            ingest_content = ingest_content.replace("{PIPELINE_SPEC}", spec_json)
        else:
            ingest_content = _load_ingest_template()
            ingest_content = ingest_content.replace("{SOURCE_NAME}", source_name)
            ingest_content = ingest_content.replace("{CONNECTION_NAME}", connection_name)

        _create_workspace_file(workspace_client, ingest_path, ingest_content)
        click.echo(f"  ✓ Created: {ingest_path}")
    except click.ClickException:
        raise
    except Exception as e:
        raise click.ClickException(f"Failed to create ingest.py: {e}")


def _create_and_show_pipeline(
    workspace_client,
    pipeline_config,
    repo_workspace_path: str,
    source_name: str,
    debug: bool,
) -> str:
    """
    Create the pipeline and display results.

    Args:
        workspace_client: The WorkspaceClient instance.
        pipeline_config: The pipeline configuration object.
        repo_workspace_path: The repo workspace path.
        source_name: The connector source name.
        debug: Whether to print debug output.

    Returns:
        The pipeline ID of the created pipeline.

    Raises:
        click.ClickException: If pipeline creation fails.
    """
    click.echo(f"\nStep 3: Creating pipeline '{pipeline_config.name}'...")
    pipeline_client = PipelineClient(workspace_client)

    try:
        pipeline_response = pipeline_client.create(
            pipeline_config,
            repo_path=repo_workspace_path,
            source_name=source_name,
        )
        pipeline_id = pipeline_response.pipeline_id

        click.echo("  ✓ Pipeline created!")

        if debug:
            click.echo(f"\n[DEBUG] Full pipeline response: {pipeline_response}")

        return pipeline_id

    except Exception as e:
        raise click.ClickException(f"Failed to create pipeline: {e}")


# ---- Managed ingestion pipeline helpers --------------------------------------

# Defaults applied to a bare-mode managed pipeline body. Managed ingestion runs
# on serverless; PREVIEW is the channel community connectors are validated on.
_MANAGED_DEFAULT_CHANNEL = "PREVIEW"
_MANAGED_DEFAULT_SERVERLESS = True


def _parse_managed_pipeline_spec(spec_input: str) -> dict:
    """Parse a managed-mode spec from a JSON string or .yaml/.json file.

    Unlike the default call, this does not run the friendly-spec validator: a
    managed spec is either a bare ``ingestion_definition`` (whose
    connection_name may come from ``--connection-name`` rather than the file) or
    a full pipeline object, neither of which matches that validator's shape.
    """
    return _parse_pipeline_spec(spec_input, validate=False)


def _resolve_managed_dest_dir(
    workspace_client, volume_path: Optional[str],
    catalog: Optional[str], schema: Optional[str], debug: bool,
) -> str:
    """Resolve (and create) the UC Volume directory for managed wheel uploads.

    An explicit ``--volume-path`` wins. Otherwise the destination is derived as
    ``/Volumes/<catalog>/<schema>/community_connector/packages``, falling back
    to ``main``/``default`` when catalog/schema were not supplied — the wheels
    only need *a* readable volume, independent of the pipeline's destination.
    """
    if volume_path:
        return _ensure_volume_directory(workspace_client, volume_path, debug)
    vol_catalog = catalog or "main"
    vol_schema = schema or "default"
    return _ensure_package_volume(workspace_client, vol_catalog, vol_schema, debug)


def _build_and_upload_managed_wheels(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    workspace_client, source_name: Optional[str], dest_dir: str,
    package_paths: tuple, debug: bool,
) -> List[str]:
    """Upload connector wheels to ``dest_dir`` for use as pipeline dependencies.

    When ``--package`` wheels are supplied they are uploaded as-is. Otherwise the
    framework + connector wheels are built from the local source tree (reusing
    the ``upload`` command's build helpers) and then uploaded.
    """
    click.echo("\nPreparing connector packages...")
    if package_paths:
        click.echo(f"  Using pre-built packages: {', '.join(package_paths)}")
        return [
            _upload_wheel(workspace_client, Path(p), dest_dir) for p in package_paths
        ]

    if not source_name:
        raise click.ClickException(
            "Building connector wheels requires a source name. "
            "Pass --package with pre-built wheels, or provide the source name."
        )

    src = _resolve_source_dir(source_name, None)
    repo_root = _resolve_repo_root_for_upload(
        src, skip_framework=False, framework_wheel_path=None
    )
    cleanup_dir = Path(tempfile.mkdtemp(prefix=f"cc-build-{source_name}-"))
    try:
        wheels = _prepare_upload_wheels(
            source_name, src, repo_root, None, None, False, cleanup_dir, debug,
        )
        return [
            _upload_wheel(workspace_client, wheel, dest_dir)
            for wheel, _kind, _built in wheels
        ]
    finally:
        if cleanup_dir.exists():
            shutil.rmtree(cleanup_dir, ignore_errors=True)


def _get_existing_pipeline_spec(
    workspace_client, pipeline_id: str, debug: bool
) -> Optional[dict]:
    """Return the existing pipeline's spec as a plain dict, or None.

    Used on update: the pipelines PUT is a full-settings replace, so we merge
    the managed fields onto this existing spec to preserve everything the CLI
    does not manage (tags, notifications, budget policy, channel, serverless,
    existing dependencies, …) instead of wiping it.
    """
    try:
        pipeline_info = workspace_client.pipelines.get(pipeline_id)
    except Exception as e:  # pragma: no cover - network/permission errors
        raise click.ClickException(f"Failed to read existing pipeline: {e}")
    spec = getattr(pipeline_info, "spec", None)
    if spec is None:
        return None
    spec_dict = spec.as_dict() if hasattr(spec, "as_dict") else dict(spec)
    if debug:
        click.echo(f"[DEBUG] Existing pipeline spec: {spec_dict}")
    return spec_dict


def _dependencies_from_spec(spec_dict: Optional[dict]) -> Optional[List[str]]:
    """Extract ``environment.dependencies`` from an existing pipeline spec dict."""
    if not spec_dict:
        return None
    environment = spec_dict.get("environment")
    dependencies = environment.get("dependencies") if isinstance(environment, dict) else None
    return list(dependencies) if dependencies else None


# pylint: disable=too-many-arguments,too-many-positional-arguments
def _managed_dependencies(
    workspace_client, spec: dict, is_full: bool, source_name: Optional[str],
    volume_path: Optional[str], catalog: Optional[str], schema: Optional[str],
    package_paths: tuple, debug: bool,
    build_wheels: bool = True, existing_dependencies: Optional[List[str]] = None,
) -> Optional[List[str]]:
    """Decide whether to build/upload wheels and return their volume paths.

    - A full spec that already declares an ``environment`` block is left
      untouched (the user handles dependencies): returns ``None``.
    - When ``build_wheels`` is False (update with no ``--source-name`` /
      ``--package``), the connector wheels are not rebuilt and the existing
      pipeline dependencies are reused instead.
    - Otherwise the connector wheels are built/uploaded and their paths returned
      for ``environment.dependencies``.
    """
    if is_full and "environment" in spec:
        click.echo(
            "\nPipeline spec already declares an 'environment'; "
            "skipping wheel build/upload."
        )
        return None

    if not build_wheels:
        click.echo(
            "\nNo --source-name or --package given; reusing the pipeline's "
            "existing connector packages."
        )
        return existing_dependencies

    dest_dir = _resolve_managed_dest_dir(
        workspace_client, volume_path, catalog, schema, debug
    )
    return _build_and_upload_managed_wheels(
        workspace_client, source_name, dest_dir, package_paths, debug
    )


def _create_managed_pipeline(workspace_client, body: dict, debug: bool) -> str:
    """POST a raw managed-ingestion pipeline body and return the new pipeline id.

    The body is sent verbatim because the installed SDK cannot model the
    COMMUNITY source type or community_connector_options.
    """
    if debug:
        click.echo(f"[DEBUG] Managed pipeline body:\n{json.dumps(body, indent=2)}")
    response = workspace_client.api_client.do(
        "POST", "/api/2.0/pipelines", body=body
    )
    pipeline_id = (response or {}).get("pipeline_id")
    if not pipeline_id:
        raise click.ClickException(
            f"Pipeline create API returned no pipeline_id. Response: {response}"
        )
    return pipeline_id


def _update_managed_pipeline(
    workspace_client, pipeline_id: str, body: dict, debug: bool
) -> None:
    """PUT a raw managed-ingestion pipeline body to replace an existing pipeline."""
    body = {**body, "id": pipeline_id}
    if debug:
        click.echo(f"[DEBUG] Managed pipeline body:\n{json.dumps(body, indent=2)}")
    workspace_client.api_client.do(
        "PUT", f"/api/2.0/pipelines/{pipeline_id}", body=body
    )


def _resolve_managed_catalog_schema(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    spec: dict, is_full: bool, catalog: Optional[str], schema: Optional[str],
    base_spec: Optional[dict] = None,
) -> Tuple[Optional[str], Optional[str]]:
    """Resolve the effective catalog/schema for a managed pipeline.

    Precedence: explicit ``--catalog``/``--schema`` win; then, for a full
    pipeline spec, the spec's top-level ``catalog``/``schema``; then the
    existing pipeline's ``catalog``/``schema`` on update (``base_spec``). This
    keeps the wheel volume and per-object destination backfill tracking real
    values rather than defaulting to ``main``/``default`` or dropping them.
    """
    if is_full:
        catalog = catalog or spec.get("catalog")
        schema = schema or spec.get("schema")
    if base_spec:
        catalog = catalog or base_spec.get("catalog")
        schema = schema or base_spec.get("schema")
    return catalog, schema


# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
def _build_managed_pipeline_body(
    workspace_client, spec: dict, pipeline_name: Optional[str], source_name: Optional[str],
    connection_name: Optional[str], catalog: Optional[str], schema: Optional[str],
    volume_path: Optional[str], package_paths: tuple, debug: bool,
    build_wheels: bool = True, base_spec: Optional[dict] = None,
) -> dict:
    """Build the full managed-ingestion pipeline body (bare or full spec).

    ``base_spec`` is the existing pipeline spec on update (None on create). For
    a bare spec it is the merge base so the full-replace PUT preserves unmanaged
    fields; for either shape it supplies catalog/schema and dependency
    fallbacks.
    """
    is_full = is_full_pipeline_spec(spec)
    if not is_full:
        try:
            validate_ingestion_definition(spec)
        except ManagedPipelineSpecError as e:
            raise click.ClickException(f"Invalid ingestion definition: {e}")

    catalog, schema = _resolve_managed_catalog_schema(
        spec, is_full, catalog, schema, base_spec
    )

    dependencies = _managed_dependencies(
        workspace_client, spec, is_full, source_name,
        volume_path, catalog, schema, package_paths, debug,
        build_wheels=build_wheels,
        existing_dependencies=_dependencies_from_spec(base_spec),
    )

    if is_full:
        return augment_full_pipeline_body(
            spec, pipeline_name, connection_name, catalog, schema, dependencies,
        )
    # On update (base_spec set) omit the managed channel/serverless defaults so
    # the pipeline's existing values are preserved by the merge.
    return build_bare_pipeline_body(
        spec, pipeline_name, connection_name, catalog, schema, dependencies,
        channel=None if base_spec else _MANAGED_DEFAULT_CHANNEL,
        serverless=None if base_spec else _MANAGED_DEFAULT_SERVERLESS,
        base=base_spec,
    )


# ---- end managed ingestion helpers -------------------------------------------


# ---- Publish (save .connector.json to the workspace) -------------------------


def _resolve_display_name(
    explicit: Optional[str], connector_spec: Optional[dict], source_name: str
) -> str:
    """Resolve the connector's user-facing display name.

    Precedence: an explicit ``--display-name`` wins; then the connector spec's
    ``display_name``; finally the technical ``source_name``. The result backs
    the ``<displayName>.connector.json`` filename, so it must be filename-safe.
    """
    display_name = explicit or (
        connector_spec.get("display_name") if connector_spec else None
    ) or source_name
    display_name = str(display_name).strip()
    if not _FILENAME_SAFE_DISPLAY_NAME_RE.match(display_name):
        raise click.ClickException(
            f"Display name '{display_name}' is not a valid filename. "
            "Use only letters, numbers, spaces, hyphens, and underscores."
        )
    return display_name


def _build_community_connector_manifest(
    source_name: str,
    display_name: str,
    connector_spec: Optional[dict],
    dependencies: Optional[List[str]],
) -> dict:
    """Build the ``.connector.json`` manifest body.

    Mirrors the webapp's ``buildCommunityConnectorAuthoringManifest`` shape: the
    connector spec YAML becomes ``connectionSpec``; ``logo``/``repositoryPath``/
    ``readmeUrl`` are left empty (the workspace UI does not consume them for
    saved connectors); the wheel volume paths become ``dependencies``.
    """
    manifest: dict = {
        "id": source_name.upper().replace("-", "_"),
        "sourceName": source_name,
        "displayName": display_name,
        "logo": None,
        "repositoryPath": "",
        "readmeUrl": "",
        "connectionSpec": connector_spec,
    }
    if dependencies:
        manifest["dependencies"] = dependencies
    return manifest


def _write_community_connector_manifest(
    workspace_client, dir_path: str, file_path: str, manifest: dict, overwrite: bool
) -> None:
    """Write the manifest to the workspace as a ``.connector.json`` file.

    Creates the ``.community-connectors`` directory (idempotent) and imports the
    file with ``format=AUTO`` so the server infers NodeType.CommunityConnector
    from the ``.connector.json`` extension — the same call the webapp makes.
    """
    try:
        workspace_client.workspace.mkdirs(dir_path)
    except Exception as e:
        if "RESOURCE_ALREADY_EXISTS" not in str(e):
            raise click.ClickException(
                f"Failed to create workspace directory {dir_path}: {e}"
            )

    content = json.dumps(manifest, indent=2) + "\n"
    content_base64 = base64.b64encode(content.encode("utf-8")).decode("utf-8")
    try:
        workspace_client.workspace.import_(
            path=file_path,
            content=content_base64,
            format=ImportFormat.AUTO,
            overwrite=overwrite,
        )
    except Exception as e:
        if not overwrite and "RESOURCE_ALREADY_EXISTS" in str(e):
            raise click.ClickException(
                f"A connector already exists at {file_path}. "
                "Re-run with --overwrite to replace it."
            )
        raise click.ClickException(f"Failed to write {file_path}: {e}")


# ---- end publish helpers -----------------------------------------------------


@click.group(cls=OrderedGroup)
@click.option("--debug", is_flag=True, help="Enable debug output")
@click.pass_context
def main(ctx: click.Context, debug: bool):
    """
    Databricks Lakeflow Community Connector CLI.

    This tool helps you set up and run community connectors
    in your Databricks workspace.

    Configuration is loaded from default_config.yaml bundled with the package.
    You can override values using CLI options or a custom --config file.
    """
    ctx.ensure_object(dict)
    ctx.obj["debug"] = debug


# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
def _create_managed_pipeline_cmd(
    pipeline_name: str,
    source_name: Optional[str],
    pipeline_spec_input: Optional[str],
    connection_name: Optional[str],
    catalog: Optional[str],
    schema: Optional[str],
    volume_path: Optional[str],
    package_paths: tuple,
    debug: bool,
) -> None:
    """Create a managed ingestion pipeline (default mode of create_pipeline)."""
    if not pipeline_spec_input and not connection_name:
        raise click.ClickException(
            "Either --pipeline-spec or --connection-name must be provided for "
            "managed ingestion pipelines. Pass --use-workspace-pipeline for the "
            "legacy workspace mode."
        )

    click.echo(f"Creating managed ingestion pipeline: {pipeline_name}")
    if pipeline_spec_input:
        spec = _parse_managed_pipeline_spec(pipeline_spec_input)
    else:
        # No spec: create an empty ingestion pipeline (connection only, no
        # objects). Tables can be added later with update_pipeline.
        click.echo(
            "  No --pipeline-spec given; creating an empty pipeline "
            "(no tables) from --connection-name."
        )
        spec = {"connection_name": connection_name, "objects": []}

    workspace_client = _make_workspace_client()
    body = _build_managed_pipeline_body(
        workspace_client, spec,
        pipeline_name=pipeline_name, source_name=source_name,
        connection_name=connection_name, catalog=catalog, schema=schema,
        volume_path=volume_path, package_paths=package_paths, debug=debug,
    )

    click.echo("\nCreating pipeline...")
    try:
        pipeline_id = _create_managed_pipeline(workspace_client, body, debug)
    except click.ClickException:
        raise
    except Exception as e:
        if debug:
            click.echo(f"\n[DEBUG] Full exception: {traceback.format_exc()}", err=True)
        raise click.ClickException(f"Failed to create pipeline: {e}")
    click.echo("  ✓ Pipeline created!")
    _print_pipeline_url(workspace_client, pipeline_id)


def _echo_create_pipeline_summary(
    source_name, pipeline_name, connection_name, pipeline_spec_input,
    package_paths, repo_config, debug,
):
    """Print a summary of the create_pipeline parameters."""
    click.echo(f"Creating connector for source: {source_name}")
    click.echo(f"Pipeline name: {pipeline_name}")
    if connection_name:
        click.echo(f"Connection name: {connection_name}")
    elif pipeline_spec_input:
        click.echo("Connection name: (from pipeline spec)")
    if not package_paths:
        click.echo(f"Using repo: {repo_config.url}")


@main.command("create_pipeline")
@click.argument("source_name")
@click.argument("pipeline_name")
@click.option(
    "--connection-name",
    "-n",
    help="Name of the UC connection to use for the connector "
    "(required if --pipeline-spec not provided)",
)
@click.option(
    "--pipeline-spec",
    "-ps",
    "pipeline_spec_input",
    help="Pipeline spec as JSON string or path to .yaml/.json file (must include connection_name)",
)
@click.option(
    "--repo-url",
    "-r",
    default=None,
    help="Git repository URL",
)
@click.option("--catalog", "-c", help="UC target catalog for the pipeline")
@click.option("--schema", "-t", help="Target schema for the pipeline")
@click.option(
    "--config",
    "-f",
    "config_file",
    type=click.Path(exists=True),
    help="Path to custom config file (overrides defaults)",
)
@click.option(
    "--package",
    "-p",
    "package_paths",
    type=click.Path(exists=True, dir_okay=False),
    multiple=True,
    help="Path to a local connector python wheel package. Can be specified multiple times. "
    "If provided, packages are uploaded to the workspace and used as pipeline dependencies.",
)
@click.option(
    "--use-local-source",
    "-u",
    "use_local_source",
    is_flag=True,
    default=False,
    help="Upload local source files (*.py, README.md, connector_spec.yaml) "
    "to sources/{source_name} in the workspace repo.",
)
@click.option(
    "--use-workspace-pipeline",
    "use_workspace_pipeline",
    is_flag=True,
    default=False,
    help="Use the legacy workspace pipeline mode (clone the repo into the "
    "workspace and run ingest.py) instead of the default managed ingestion "
    "pipeline.",
)
@click.option(
    "--volume-path",
    "-v",
    "volume_path",
    default=None,
    help="UC Volume directory for the connector wheels in managed mode. "
    "Defaults to /Volumes/<catalog>/<schema>/community_connector/packages.",
)
@click.pass_context
# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
def create_pipeline(
    ctx: click.Context,
    source_name: str,
    pipeline_name: str,
    connection_name: Optional[str],
    pipeline_spec_input: Optional[str],
    config_file: Optional[str],
    repo_url: Optional[str],
    catalog: Optional[str],
    schema: Optional[str],
    package_paths: tuple,
    use_local_source: bool,
    use_workspace_pipeline: bool,
    volume_path: Optional[str],
):
    """
    Create a community connector pipeline.

    SOURCE_NAME is the name of the connector source (e.g., 'github', 'stripe', 'hubspot').

    PIPELINE_NAME is a unique name for this pipeline instance.

    By default this creates a *managed ingestion* pipeline: the connector's
    Python wheels are built and uploaded to a UC Volume, and the pipeline's
    ``ingestion_definition`` is set from --pipeline-spec. Pass
    --use-workspace-pipeline for the legacy mode that clones the repo into the
    workspace and runs ingest.py.

    Managed mode: provide either --pipeline-spec or --connection-name.
    --pipeline-spec may be a bare ingestion definition (connection_name +
    objects) or a full pipeline spec (containing an 'ingestion_definition'
    block). With only --connection-name (no spec) an empty pipeline is created
    (a connection but no tables) that you can populate later with
    update_pipeline. Wheels are built from the local source unless --package
    supplies pre-built ones. If a full spec already declares an 'environment',
    wheel build/upload is skipped.

    Workspace mode: either --connection-name or --pipeline-spec must be
    provided; when --package is given the uploaded wheels are used and no repo
    is cloned; otherwise a Git repo is cloned into the workspace.

    \b
    Example:
        # Managed ingestion (default):
        community-connector create_pipeline github my_pipeline \\
            -ps spec.yaml -n my_conn -c main -t raw
        community-connector create_pipeline github my_pipeline \\
            -ps full_pipeline.yaml
        # Empty managed pipeline (add tables later):
        community-connector create_pipeline github my_pipeline \\
            -n my_conn -c main -t raw
        # Legacy workspace pipeline:
        community-connector create_pipeline github my_pipeline \\
            -n my_conn --use-workspace-pipeline
    """
    debug = ctx.obj.get("debug", False)

    if not use_workspace_pipeline:
        _create_managed_pipeline_cmd(
            pipeline_name=pipeline_name,
            source_name=source_name,
            pipeline_spec_input=pipeline_spec_input,
            connection_name=connection_name,
            catalog=catalog,
            schema=schema,
            volume_path=volume_path,
            package_paths=package_paths,
            debug=debug,
        )
        return

    if not connection_name and not pipeline_spec_input:
        raise click.ClickException(
            "Either --connection-name or --pipeline-spec must be provided"
        )

    workspace_path, repo_config, pipeline_config = build_config(
        source_name=source_name,
        pipeline_name=pipeline_name,
        repo_url=repo_url,
        catalog=catalog,
        schema=schema,
        config_file=config_file,
    )

    _echo_create_pipeline_summary(
        source_name, pipeline_name, connection_name, pipeline_spec_input,
        package_paths, repo_config, debug,
    )

    if debug:
        click.echo(f"[DEBUG] workspace_path (before resolution): {workspace_path}")
        click.echo(f"[DEBUG] Repo config: {repo_config}")
        click.echo(f"[DEBUG] Pipeline config: {pipeline_config}")

    workspace_client = _make_workspace_client()
    current_user = workspace_client.current_user.me()
    workspace_path = _resolve_workspace_paths(
        workspace_path, repo_config, pipeline_config, current_user.user_name
    )

    if debug:
        click.echo(f"[DEBUG] Resolved workspace_path: {workspace_path}")
        click.echo(f"[DEBUG] Resolved repo.path: {repo_config.path}")
        click.echo(f"[DEBUG] Resolved root_path: {pipeline_config.root_path}")
        click.echo(f"[DEBUG] Resolved libraries: {pipeline_config.libraries}")

    _ensure_parent_directory(workspace_client, workspace_path)

    if package_paths:
        click.echo(f"Using local connector packages: {', '.join(package_paths)}")
        _setup_workspace_for_packages(workspace_client, workspace_path)
    else:
        _create_repo_and_cleanup(workspace_client, repo_config, debug)

    if use_local_source:
        _upload_source_files(workspace_client, source_name, workspace_path, debug)

    _create_ingest_file(
        workspace_client, workspace_path, source_name,
        connection_name, pipeline_spec_input, debug,
    )

    pipeline_id = _create_and_show_pipeline(
        workspace_client, pipeline_config, workspace_path, source_name, debug,
    )

    if package_paths:
        _upload_packages_and_update_pipeline(
            workspace_client, pipeline_id, package_paths, pipeline_config, debug,
        )

    _print_pipeline_url(workspace_client, pipeline_id)


def _get_ingest_path_from_pipeline(pipeline_info) -> Optional[str]:
    """
    Extract the ingest.py path from the pipeline's library configuration or root_path.

    Args:
        pipeline_info: The GetPipelineResponse from the pipelines API.

    Returns:
        The workspace path to ingest.py, or None if not found.
    """
    # Try to get the path from spec
    if hasattr(pipeline_info, "spec") and pipeline_info.spec:
        spec = pipeline_info.spec

        # First, try to find ingest.py in the libraries
        if hasattr(spec, "libraries") and spec.libraries:
            for lib in spec.libraries:
                # Check file library
                if hasattr(lib, "file") and lib.file and hasattr(lib.file, "path"):
                    path = lib.file.path
                    if path and "ingest.py" in path:
                        return path
                # Check notebook library (less likely but possible)
                if hasattr(lib, "notebook") and lib.notebook and hasattr(lib.notebook, "path"):
                    path = lib.notebook.path
                    if path and "ingest" in path:
                        # For notebook, append .py extension assumption
                        return path + ".py" if not path.endswith(".py") else path

        # Fall back to root_path + /ingest.py
        if hasattr(spec, "root_path") and spec.root_path:
            return f"{spec.root_path}/ingest.py"

    return None


def _read_workspace_file(workspace_client, path: str) -> str:
    """
    Read a file from the Databricks workspace.

    Args:
        workspace_client: The WorkspaceClient instance.
        path: The workspace path to the file.

    Returns:
        The file contents as a string.

    Raises:
        click.ClickException: If the file cannot be read.
    """
    try:
        export_response = workspace_client.workspace.export(path=path)
        if export_response.content:
            content_bytes = base64.b64decode(export_response.content)
            return content_bytes.decode("utf-8")
        raise click.ClickException(f"File is empty: {path}")
    except Exception as e:
        if "RESOURCE_DOES_NOT_EXIST" in str(e) or "does not exist" in str(e).lower():
            raise click.ClickException(f"File not found: {path}")
        raise click.ClickException(f"Failed to read file {path}: {e}")


def _extract_source_name_from_ingest(content: str) -> Optional[str]:
    """
    Extract the source_name from an existing ingest.py file.

    Args:
        content: The content of the ingest.py file.

    Returns:
        The source_name value, or None if not found.
    """
    # Match: source_name = "github" or source_name = 'github'
    match = re.search(r'source_name\s*=\s*["\']([^"\']+)["\']', content)
    if match:
        return match.group(1)
    return None


def _generate_ingest_content(source_name: str, pipeline_spec: dict) -> str:
    """
    Generate the ingest.py content from a pipeline spec.

    Args:
        source_name: The connector source name.
        pipeline_spec: The parsed pipeline spec dictionary.

    Returns:
        The generated ingest.py content.
    """
    content = _load_ingest_template("ingest_template_base.py")
    content = content.replace("{SOURCE_NAME}", source_name)
    spec_json = json.dumps(pipeline_spec, indent=4)
    return content.replace("{PIPELINE_SPEC}", spec_json)


def _print_pipeline_success(workspace_client, pipeline_id: str) -> None:
    """Print success message with pipeline URL."""
    workspace_host = workspace_client.config.host
    if workspace_host and workspace_host.endswith("/"):
        workspace_host = workspace_host[:-1]
    pipeline_url = f"{workspace_host}/pipelines/{pipeline_id}"

    click.echo(f"\n{'=' * 60}")
    click.echo("Pipeline updated successfully!")
    click.echo(f"View pipeline: {pipeline_url}")
    click.echo(f"{'=' * 60}")
    click.echo("\nNote: Run the pipeline to apply the new configuration.")


# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
def _update_managed_pipeline_cmd(
    pipeline_name: str,
    source_name: Optional[str],
    pipeline_spec_input: Optional[str],
    connection_name: Optional[str],
    catalog: Optional[str],
    schema: Optional[str],
    volume_path: Optional[str],
    package_paths: tuple,
    debug: bool,
) -> None:
    """Update a managed ingestion pipeline (default mode of update_pipeline)."""
    if not pipeline_spec_input:
        raise click.ClickException(
            "--pipeline-spec is required for managed ingestion pipelines. "
            "Pass --use-workspace-pipeline for the legacy workspace mode."
        )

    click.echo(f"Updating managed ingestion pipeline: {pipeline_name}")
    spec = _parse_managed_pipeline_spec(pipeline_spec_input)

    workspace_client = _make_workspace_client()
    try:
        pipeline_id = _find_pipeline_by_name(workspace_client, pipeline_name)
        click.echo(f"  ✓ Found pipeline ID: {pipeline_id}")

        # Fetch the existing spec so the full-replace PUT preserves unmanaged
        # fields (tags, notifications, budget, channel, serverless, …) and so
        # catalog/schema/dependencies fall back to the live pipeline.
        base_spec = _get_existing_pipeline_spec(workspace_client, pipeline_id, debug)

        # Only rebuild wheels when the caller asked for it via --source-name or
        # --package; otherwise the existing dependencies (from base_spec) are
        # reused so the packages are left untouched.
        build_wheels = bool(source_name or package_paths)

        body = _build_managed_pipeline_body(
            workspace_client, spec,
            pipeline_name=pipeline_name, source_name=source_name,
            connection_name=connection_name, catalog=catalog, schema=schema,
            volume_path=volume_path, package_paths=package_paths, debug=debug,
            build_wheels=build_wheels, base_spec=base_spec,
        )

        click.echo("\nUpdating pipeline...")
        _update_managed_pipeline(workspace_client, pipeline_id, body, debug)
        click.echo("  ✓ Pipeline updated!")
        _print_pipeline_success(workspace_client, pipeline_id)
    except click.ClickException:
        raise
    except Exception as e:
        if debug:
            click.echo(f"\n[DEBUG] Full exception: {traceback.format_exc()}", err=True)
        raise click.ClickException(f"Failed to update pipeline: {e}")


def _update_ingest_from_spec(
    workspace_client, pipeline_info, pipeline_spec_input: str, debug: bool,
) -> None:
    """Read existing ingest.py, extract source_name, validate new spec, and overwrite."""
    ingest_path = _get_ingest_path_from_pipeline(pipeline_info)
    if not ingest_path:
        raise click.ClickException(
            "Could not determine ingest.py path from pipeline configuration. "
            "Please ensure the pipeline was created with community-connector CLI."
        )

    click.echo(f"  ✓ Found ingest.py at: {ingest_path}")

    click.echo("\nReading existing ingest.py...")
    existing_content = _read_workspace_file(workspace_client, ingest_path)
    source_name = _extract_source_name_from_ingest(existing_content)

    if not source_name:
        raise click.ClickException(
            "Could not extract source_name from existing ingest.py. "
            "Please ensure the file was created with community-connector CLI."
        )

    click.echo(f"  ✓ Detected source: {source_name}")

    click.echo("\nValidating pipeline spec...")
    pipeline_spec = _parse_pipeline_spec(pipeline_spec_input)
    click.echo("  ✓ Pipeline spec is valid")

    if debug:
        click.echo(f"[DEBUG] New pipeline spec: {pipeline_spec}")

    click.echo("\nUpdating ingest.py...")
    ingest_content = _generate_ingest_content(source_name, pipeline_spec)
    _create_workspace_file(workspace_client, ingest_path, ingest_content)
    click.echo(f"  ✓ Updated: {ingest_path}")


def _upload_packages_for_update(
    workspace_client, pipeline_id: str, pipeline_info,
    package_paths: tuple, debug: bool,
) -> None:
    """Upload packages and update pipeline dependencies for an existing pipeline."""
    click.echo(f"\nUsing local connector packages: {', '.join(package_paths)}")

    spec = pipeline_info.spec
    pkg_catalog = spec.catalog
    pkg_schema = spec.schema

    if not pkg_catalog or not pkg_schema:
        raise click.ClickException(
            "Cannot upload packages: pipeline has no catalog/schema assigned. "
            "Update the pipeline to set catalog and schema first."
        )

    if debug:
        click.echo(f"[DEBUG] Using catalog={pkg_catalog}, schema={pkg_schema}")

    dest_paths = _upload_packages(
        workspace_client, package_paths, pkg_catalog, pkg_schema, debug
    )

    click.echo("\nUpdating pipeline dependencies...")
    _update_pipeline_with_packages(workspace_client, pipeline_id, dest_paths)
    click.echo("  ✓ Pipeline dependencies updated")


@main.command("update_pipeline")
@click.argument("pipeline_name")
@click.option(
    "--pipeline-spec",
    "-ps",
    "pipeline_spec_input",
    default=None,
    help="Pipeline spec as JSON string or path to .yaml/.json file (must include connection_name). "
    "If omitted and --package is provided, only packages are updated.",
)
@click.option(
    "--package",
    "-p",
    "package_paths",
    type=click.Path(exists=True, dir_okay=False),
    multiple=True,
    help="Path to a local connector python wheel package. Can be specified multiple times. "
    "If provided, packages are uploaded and the pipeline is updated to use them.",
)
@click.option(
    "--source-name",
    "-s",
    "source_name",
    default=None,
    help="Connector source name, used to build wheels in managed mode.",
)
@click.option("--connection-name", "-n", "connection_name", default=None,
              help="UC connection name (managed mode).")
@click.option("--catalog", "-c", default=None, help="UC target catalog (managed mode).")
@click.option("--schema", "-t", default=None, help="Target schema (managed mode).")
@click.option(
    "--volume-path",
    "-v",
    "volume_path",
    default=None,
    help="UC Volume directory for the connector wheels in managed mode. "
    "Defaults to /Volumes/<catalog>/<schema>/community_connector/packages.",
)
@click.option(
    "--use-workspace-pipeline",
    "use_workspace_pipeline",
    is_flag=True,
    default=False,
    help="Use the legacy workspace pipeline mode (update ingest.py / packages) "
    "instead of the default managed ingestion pipeline.",
)
@click.pass_context
# pylint: disable=too-many-arguments,too-many-positional-arguments
def update_pipeline(
    ctx: click.Context,
    pipeline_name: str,
    pipeline_spec_input: Optional[str],
    package_paths: tuple,
    source_name: Optional[str],
    connection_name: Optional[str],
    catalog: Optional[str],
    schema: Optional[str],
    volume_path: Optional[str],
    use_workspace_pipeline: bool,
):
    """
    Update an existing community connector pipeline.

    PIPELINE_NAME is the name of the pipeline to update.

    By default this updates a *managed ingestion* pipeline: --pipeline-spec is
    rebuilt into the pipeline's ingestion_definition and the connector wheels
    are rebuilt/uploaded (unless a full spec already declares an
    'environment'). Pass --use-workspace-pipeline for the legacy mode that
    rewrites ingest.py and/or updates package dependencies.

    Managed mode requires --pipeline-spec. Legacy mode requires at least one of
    --pipeline-spec or --package.

    \b
    Example:
        # Managed ingestion (default):
        community-connector update_pipeline my_pipeline -ps spec.yaml -s github
        # Legacy workspace pipeline:
        community-connector update_pipeline my_pipeline -ps spec.yaml \\
            --use-workspace-pipeline
        community-connector update_pipeline my_pipeline -p connector.whl \\
            --use-workspace-pipeline
    """
    debug = ctx.obj.get("debug", False)

    if not use_workspace_pipeline:
        _update_managed_pipeline_cmd(
            pipeline_name=pipeline_name,
            source_name=source_name,
            pipeline_spec_input=pipeline_spec_input,
            connection_name=connection_name,
            catalog=catalog,
            schema=schema,
            volume_path=volume_path,
            package_paths=package_paths,
            debug=debug,
        )
        return

    if not pipeline_spec_input and not package_paths:
        raise click.ClickException(
            "At least one of --pipeline-spec or --package must be provided"
        )

    workspace_client = _make_workspace_client()
    pipeline_client = PipelineClient(workspace_client)

    try:
        click.echo(f"Finding pipeline: {pipeline_name}")
        pipeline_id = _find_pipeline_by_name(workspace_client, pipeline_name)
        click.echo(f"  ✓ Found pipeline ID: {pipeline_id}")

        pipeline_info = pipeline_client.get(pipeline_id)
        if debug:
            click.echo(f"[DEBUG] Pipeline spec: {pipeline_info.spec}")

        if pipeline_spec_input:
            _update_ingest_from_spec(
                workspace_client, pipeline_info, pipeline_spec_input, debug,
            )

        if package_paths:
            _upload_packages_for_update(
                workspace_client, pipeline_id, pipeline_info, package_paths, debug,
            )

        _print_pipeline_success(workspace_client, pipeline_id)

    except click.ClickException:
        raise
    except Exception as e:
        if debug:
            click.echo(f"\n[DEBUG] Full exception: {traceback.format_exc()}", err=True)
        raise click.ClickException(f"Failed to update pipeline: {e}")


@main.command("run_pipeline")
@click.argument("pipeline_name")
@click.option("--full-refresh", is_flag=True, help="Run a full refresh instead of incremental")
@click.pass_context
def run_pipeline(ctx: click.Context, pipeline_name: str, full_refresh: bool):
    """
    Run a community connector pipeline.

    PIPELINE_NAME is the name of the pipeline to run.

    \b
    Example:
        community-connector run_pipeline my_github_pipeline
        community-connector run_pipeline my_github_pipeline --full-refresh
    """
    debug = ctx.obj.get("debug", False)

    workspace_client = _make_workspace_client()
    pipeline_client = PipelineClient(workspace_client)

    try:
        # Find pipeline by name
        pipeline_id = _find_pipeline_by_name(workspace_client, pipeline_name)

        click.echo(f"Starting pipeline: {pipeline_name} (ID: {pipeline_id})")

        update_info = pipeline_client.start(pipeline_id, full_refresh=full_refresh)

        click.echo("  ✓ Pipeline run started!")

        if update_info and hasattr(update_info, "update_id"):
            click.echo(f"  Update ID: {update_info.update_id}")

        # Build the pipeline URL
        workspace_host = workspace_client.config.host
        if workspace_host and workspace_host.endswith("/"):
            workspace_host = workspace_host[:-1]
        pipeline_url = f"{workspace_host}/pipelines/{pipeline_id}"

        click.echo(f"\nView pipeline: {pipeline_url}")

        if debug and update_info:
            click.echo(f"\n[DEBUG] Update info: {update_info}")

    except click.ClickException:
        raise
    except Exception as e:
        raise click.ClickException(f"Failed to start pipeline: {e}")


@main.command("show_pipeline")
@click.argument("pipeline_name")
@click.pass_context
def show_pipeline(ctx: click.Context, pipeline_name: str):
    """
    Show status of a community connector pipeline.

    PIPELINE_NAME is the name of the pipeline to check.

    \b
    Example:
        community-connector show_pipeline my_github_pipeline
    """
    debug = ctx.obj.get("debug", False)

    workspace_client = _make_workspace_client()
    pipeline_client = PipelineClient(workspace_client)

    try:
        # Find pipeline by name
        pipeline_id = _find_pipeline_by_name(workspace_client, pipeline_name)
        pipeline_info = pipeline_client.get(pipeline_id)

        click.echo("Pipeline Status")
        click.echo(f"{'=' * 40}")
        click.echo(f"  Name:   {pipeline_info.name}")
        click.echo(f"  ID:     {pipeline_info.pipeline_id}")
        click.echo(f"  State:  {pipeline_info.state}")

        # Show latest update info if available
        if hasattr(pipeline_info, "latest_updates") and pipeline_info.latest_updates:
            latest = pipeline_info.latest_updates[0]
            click.echo("\nLatest Update:")
            click.echo(f"  Update ID:   {latest.update_id}")
            click.echo(f"  State:       {latest.state}")
            if hasattr(latest, "creation_time") and latest.creation_time:
                click.echo(f"  Started:     {latest.creation_time}")

        # Build the pipeline URL
        workspace_host = workspace_client.config.host
        if workspace_host and workspace_host.endswith("/"):
            workspace_host = workspace_host[:-1]
        pipeline_url = f"{workspace_host}/pipelines/{pipeline_id}"

        click.echo(f"\nView pipeline: {pipeline_url}")

        if debug:
            click.echo(f"\n[DEBUG] Full pipeline info: {pipeline_info}")

    except click.ClickException:
        raise
    except Exception as e:
        raise click.ClickException(f"Failed to get pipeline status: {e}")


@main.command("create_connection")
@click.argument("source_name")
@click.argument("connection_name")
@click.option(
    "--options",
    "-o",
    required=True,
    help='Connection options as JSON string (e.g., \'{"key": "value"}\')',
)
@click.option(
    "--auth-type",
    "auth_type",
    type=click.Choice(list(AUTH_TYPE_CHOICES), case_sensitive=False),
    default=None,
    help=(
        "Authentication mode for the COMMUNITY connection. If omitted, it is "
        "taken from the connector spec's oauth.flow, or 'static' when the spec "
        "has no oauth block. 'static' accepts arbitrary key/value options; "
        "OAuth modes require a fixed set of OAuth options and set "
        "'community_oauth_flow' automatically."
    ),
)
@click.option(
    "--redirect-port",
    "redirect_port",
    type=int,
    default=None,
    help=(
        "Loopback port for the OAuth U2M redirect (only used with the u2m "
        "flow). Defaults to an OS-assigned free port."
    ),
)
@click.option(
    "--spec",
    "-s",
    "spec_path",
    default=None,
    help="Optional: local path to connector_spec.yaml, or a GitHub repo URL "
    "(e.g., https://github.com/myorg/myrepo). "
    "If a URL, the spec is fetched from sources/{source_name}/connector_spec.yaml in that repo.",
)
@click.pass_context
def create_connection(
    ctx: click.Context,
    source_name: str,
    connection_name: str,
    options: str,
    auth_type: Optional[str],
    redirect_port: Optional[int],
    spec_path: Optional[str],
):
    """
    Create a UC connection for community connectors.

    SOURCE_NAME is the name of the connector source (e.g., 'github', 'stripe', 'hubspot').

    CONNECTION_NAME is the name for the new connection.

    The connection type is set to COMMUNITY. The auth mode is taken from the
    connector spec's oauth.flow when --auth-type is omitted (or 'static' if the
    spec has no oauth block); pass --auth-type only to override:

    \b
      - static       arbitrary key/value options; no OAuth flow.
      - m2m          requires client_id, client_secret, token_endpoint.
      - u2m          requires client_id, client_secret, authorization_endpoint,
                     token_endpoint. The CLI opens a browser, runs the OAuth
                     authorization-code + PKCE flow against a localhost
                     loopback redirect, and injects the captured authorization
                     code into the connection options.
      - u2m_per_user requires client_id, client_secret, authorization_endpoint,
                     token_endpoint. The per-user OAuth happens at runtime per
                     end-user; the connection only stores app config.

    For OAuth modes the spec's oauth block supplies the endpoints and scope, so
    the user typically only passes client_id + client_secret.

    Connection options are validated against the connector spec (connector_spec.yaml).
    The externalOptionsAllowList is automatically added from the spec.

    \b
    Example:
        community-connector create_connection github my_github_conn \\
            -o '{"token": "ghp_xxxx"}'

        # OAuth connector whose spec declares oauth.flow (no --auth-type needed):
        community-connector create_connection gmail my_gmail_conn \\
            -o '{"client_id":"...","client_secret":"..."}'

        # Override the auth type explicitly:
        community-connector create_connection github my_github_conn \\
            --auth-type m2m \\
            -o '{"client_id":"...","client_secret":"...",
                 "token_endpoint":"https://idp/token"}'

        # With custom spec file:
        community-connector create_connection github my_github_conn \\
            -o '{"token": "ghp_xxxx"}' --spec ./my_connector_spec.yaml

        # With custom GitHub repo (fetches from sources/github/connector_spec.yaml in that repo):
        community-connector create_connection github my_github_conn \\
            -o '{"token": "ghp_xxxx"}' --spec https://github.com/myorg/myrepo
    """
    debug = ctx.obj.get("debug", False)

    click.echo(f"Creating connection for source: {source_name}")
    click.echo(f"Connection name: {connection_name}")
    click.echo(f"Connection type: {CONNECTION_TYPE}")

    options_dict = _prepare_connection_options(
        source_name, options, spec_path, debug, auth_type, redirect_port
    )

    workspace_client = _make_workspace_client()
    body = {
        "name": connection_name,
        "connection_type": CONNECTION_TYPE,
        "options": options_dict,
        "comment": "created by lakeflow community-connector CLI tool",
    }

    if debug:
        click.echo(f"[DEBUG] API request body: {body}")

    try:
        connection_info = workspace_client.api_client.do(
            "POST", "/api/2.1/unity-catalog/connections", body=body
        )
        click.echo("  ✓ Connection created!")
        click.echo(f"\n{'=' * 60}")
        click.echo(f"Connection Name: {connection_info.get('name', connection_name)}")
        click.echo(f"Connection ID:   {connection_info.get('connection_id', 'N/A')}")
        click.echo(f"{'=' * 60}")
        if debug:
            click.echo(f"\n[DEBUG] Full connection info: {connection_info}")
    except Exception as e:
        _handle_api_error(e, "create", debug)


@main.command("update_connection")
@click.argument("source_name")
@click.argument("connection_name")
@click.option(
    "--options",
    "-o",
    required=True,
    help='Connection options as JSON string (e.g., \'{"key": "value"}\')',
)
@click.option(
    "--auth-type",
    "auth_type",
    type=click.Choice(list(AUTH_TYPE_CHOICES), case_sensitive=False),
    default=None,
    help=(
        "Authentication mode for the COMMUNITY connection. If omitted, it is "
        "taken from the connector spec's oauth.flow (or 'static'). Must match "
        "the mode the connection was created with — the auth mode itself can't "
        "be switched on update. For the u2m flow this re-runs the browser "
        "authorization-code flow and refreshes the stored OAuth grant."
    ),
)
@click.option(
    "--redirect-port",
    "redirect_port",
    type=int,
    default=None,
    help=(
        "Loopback port for the OAuth U2M redirect (only used with the u2m "
        "flow). Defaults to an OS-assigned free port."
    ),
)
@click.option(
    "--spec",
    "-s",
    "spec_path",
    default=None,
    help="Optional: local path to connector_spec.yaml, or a GitHub repo URL "
    "(e.g., https://github.com/myorg/myrepo). "
    "If a URL, the spec is fetched from sources/{source_name}/connector_spec.yaml in that repo.",
)
@click.pass_context
def update_connection(
    ctx: click.Context,
    source_name: str,
    connection_name: str,
    options: str,
    auth_type: Optional[str],
    redirect_port: Optional[int],
    spec_path: Optional[str],
):
    """
    Update a UC connection for community connectors.

    SOURCE_NAME is the name of the connector source (e.g., 'github', 'stripe', 'hubspot').

    CONNECTION_NAME is the name of the existing connection to update.

    The auth mode is taken from the connector spec's oauth.flow when
    --auth-type is omitted (or 'static'). The mode is fixed at creation time
    and cannot be changed here — recreate the connection to switch between
    static, m2m, u2m, and u2m_per_user modes. For the u2m flow the update
    re-runs the browser authorization-code + PKCE flow and writes a fresh
    authorization_code / pkce_verifier / oauth_redirect_uri, which is how you
    refresh an expired or revoked OAuth grant without recreating the connection.

    Connection options are validated against the connector spec (connector_spec.yaml).
    The externalOptionsAllowList is automatically added from the spec.

    \b
    Example:
        community-connector update_connection github my_github_conn \\
            -o '{"token": "ghp_xxxx"}'

        # Refresh a U2M OAuth grant (spec declares oauth.flow; re-runs the flow):
        community-connector update_connection gmail my_gmail_conn \\
            -o '{"client_id":"...","client_secret":"..."}'

        # With custom spec file:
        community-connector update_connection github my_github_conn \\
            -o '{"token": "ghp_xxxx"}' --spec ./my_connector_spec.yaml

        # With custom GitHub repo (fetches from sources/github/connector_spec.yaml in that repo):
        community-connector update_connection github my_github_conn \\
            -o '{"token": "ghp_xxxx"}' --spec https://github.com/myorg/myrepo
    """
    debug = ctx.obj.get("debug", False)

    click.echo(f"Updating connection for source: {source_name}")
    click.echo(f"Connection name: {connection_name}")

    options_dict = _prepare_connection_options(
        source_name, options, spec_path, debug, auth_type, redirect_port
    )

    workspace_client = _make_workspace_client()
    body = {"name": connection_name, "options": options_dict}

    if debug:
        click.echo(f"[DEBUG] API request body: {body}")

    try:
        connection_info = workspace_client.api_client.do(
            "PATCH", f"/api/2.1/unity-catalog/connections/{connection_name}", body=body
        )
        click.echo("  ✓ Connection updated!")
        click.echo(f"\n{'=' * 60}")
        click.echo(f"Connection Name: {connection_info.get('name', connection_name)}")
        click.echo(f"Connection ID:   {connection_info.get('connection_id', 'N/A')}")
        click.echo(f"{'=' * 60}")
        if debug:
            click.echo(f"\n[DEBUG] Full connection info: {connection_info}")
    except Exception as e:
        _handle_api_error(e, "update", debug)


@main.command("upload")
@click.argument("source_name")
@click.option(
    "--volume-path",
    "-v",
    required=True,
    help="UC Volume directory to upload wheels into, "
    "e.g. /Volumes/main/default/community_connector/packages. "
    "The volume and any missing subdirectories are created automatically.",
)
@click.option(
    "--wheel",
    "wheel_path",
    type=click.Path(exists=True, dir_okay=False),
    help="Pre-built connector wheel; skip building it.",
)
@click.option(
    "--framework-wheel",
    "framework_wheel_path",
    type=click.Path(exists=True, dir_okay=False),
    help="Pre-built framework (root) wheel; skip building it.",
)
@click.option(
    "--skip-framework",
    is_flag=True,
    help="Do not upload the framework wheel "
    "(use when it is already present on the volume from a prior run).",
)
@click.option(
    "--source-dir",
    type=click.Path(exists=True, file_okay=False),
    help="Override the connector source directory (default: locate sources/<source_name>/).",
)
@click.option(
    "--keep-wheel",
    "keep_wheel_dir",
    type=click.Path(file_okay=False),
    help="After upload, copy any wheels built in this run into this local directory.",
)
@click.pass_context
def upload(
    ctx: click.Context,
    source_name: str,
    volume_path: str,
    wheel_path: Optional[str],
    framework_wheel_path: Optional[str],
    skip_framework: bool,
    source_dir: Optional[str],
    keep_wheel_dir: Optional[str],
):
    """
    Build and upload connector wheels to a UC Volume.

    By default uploads two wheels: the root framework wheel
    (``lakeflow_community_connectors-*.whl``) and the connector wheel
    (``lakeflow_community_connectors_<source>-*.whl``). The connector wheel
    declares the framework as a runtime dep, so shipping both keeps clusters
    from trying to fetch the framework from PyPI.

    Use ``--skip-framework`` once the framework wheel is already on the volume.

    Example:

        community-connector upload example \
            --volume-path /Volumes/main/default/community_connector/packages
    """
    debug = ctx.obj.get("debug", False)

    if skip_framework and framework_wheel_path:
        raise click.ClickException(
            "--skip-framework and --framework-wheel are mutually exclusive."
        )

    workspace_client = _make_workspace_client()
    click.echo(f"Uploading connector: {source_name}")

    click.echo("\nStep 1: Ensuring destination volume and directory exist...")
    dest_dir = _ensure_volume_directory(workspace_client, volume_path, debug)
    click.echo(f"  Destination: {dest_dir}")

    src = _resolve_source_dir(source_name, source_dir, hint=_SOURCE_DIR_HINT)
    repo_root = _resolve_repo_root_for_upload(src, skip_framework, framework_wheel_path)

    cleanup_dir: Optional[Path] = None
    try:
        cleanup_dir = Path(tempfile.mkdtemp(prefix=f"cc-build-{source_name}-"))
        wheels = _prepare_upload_wheels(
            source_name, src, repo_root, wheel_path, framework_wheel_path,
            skip_framework, cleanup_dir, debug,
        )

        click.echo("\nStep 3: Uploading wheels...")
        dest_paths = [
            _upload_wheel(workspace_client, wheel, dest_dir)
            for wheel, _kind, _built in wheels
        ]

        if keep_wheel_dir:
            _retain_built_wheels(wheels, keep_wheel_dir)

        _echo_upload_summary(dest_paths)
    finally:
        if cleanup_dir and cleanup_dir.exists():
            shutil.rmtree(cleanup_dir, ignore_errors=True)


@main.command("publish")
@click.argument("source_name")
@click.option(
    "--display-name",
    "-d",
    "display_name",
    default=None,
    help="User-facing name for the connector (backs the <name>.connector.json "
    "filename and the Add Data tile). Defaults to the spec's display_name, "
    "then the source name.",
)
@click.option(
    "--spec",
    "-s",
    "spec_path",
    default=None,
    help="Optional: local path to connector_spec.yaml, or a GitHub repo URL. "
    "If a URL, the spec is fetched from sources/{source_name}/connector_spec.yaml.",
)
@click.option(
    "--package",
    "-p",
    "package_paths",
    type=click.Path(exists=True, dir_okay=False),
    multiple=True,
    help="Path to a pre-built connector wheel. Can be given multiple times. "
    "When provided, wheels are uploaded as-is instead of being built from source.",
)
@click.option(
    "--volume-path",
    "-v",
    "volume_path",
    default=None,
    help="UC Volume directory for the connector wheels. Defaults to "
    "/Volumes/<catalog>/<schema>/community_connector/packages.",
)
@click.option("--catalog", "-c", default=None, help="UC catalog for the wheel volume.")
@click.option("--schema", "-t", default=None, help="Schema for the wheel volume.")
@click.option(
    "--overwrite",
    is_flag=True,
    default=False,
    help="Overwrite an existing connector saved at the same path.",
)
@click.pass_context
# pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
def publish(
    ctx: click.Context,
    source_name: str,
    display_name: Optional[str],
    spec_path: Optional[str],
    package_paths: tuple,
    volume_path: Optional[str],
    catalog: Optional[str],
    schema: Optional[str],
    overwrite: bool,
):
    """
    Publish a community connector to your workspace as a `.connector.json` asset.

    SOURCE_NAME is the name of the connector source (e.g., 'github', 'stripe').

    Writes a workspace file at
    ``/Users/<you>/.community-connectors/<display_name>.connector.json``. The
    server infers the CommunityConnector asset type from the `.connector.json`
    extension, and the saved connector appears as a "Custom" tile in Add Data.

    The manifest's ``connectionSpec`` is read from the connector's
    ``connector_spec.yaml``. By default the framework + connector wheels are
    built from the local source, uploaded to a UC Volume, and recorded in
    ``dependencies``; pass --package (pre-built wheels) and/or --volume-path to
    reuse pre-built wheels instead of building from source.

    \b
    Example:
        # Build wheels from source and publish:
        community-connector publish github
        # Use a pre-built wheel, custom display name:
        community-connector publish github -d "My GitHub" -p ./connector.whl
    """
    debug = ctx.obj.get("debug", False)

    click.echo(f"Publishing community connector: {source_name}")

    # `_load_connector_spec` already warns with the reason when it can't load a
    # spec; only add the consequence here so the message isn't duplicated.
    connector_spec = _load_connector_spec(source_name, spec_path)
    if connector_spec is None:
        click.echo("  Publishing with a null connectionSpec.", err=True)

    resolved_display_name = _resolve_display_name(
        display_name, connector_spec, source_name
    )
    click.echo(f"Display name: {resolved_display_name}")

    workspace_client = _make_workspace_client()

    dest_dir = _resolve_managed_dest_dir(
        workspace_client, volume_path, catalog, schema, debug
    )
    dependencies = _build_and_upload_managed_wheels(
        workspace_client, source_name, dest_dir, package_paths, debug
    )

    manifest = _build_community_connector_manifest(
        source_name, resolved_display_name, connector_spec, dependencies
    )
    if debug:
        click.echo(f"[DEBUG] Manifest:\n{json.dumps(manifest, indent=2)}")

    current_user = workspace_client.current_user.me()
    dir_path = f"/Users/{current_user.user_name}/{COMMUNITY_CONNECTORS_DIR_NAME}"
    file_path = f"{dir_path}/{resolved_display_name}{COMMUNITY_CONNECTOR_EXTENSION}"

    click.echo(f"\nWriting connector to: {file_path}")
    _write_community_connector_manifest(
        workspace_client, dir_path, file_path, manifest, overwrite
    )
    click.echo("  ✓ Published!")
    click.echo(f"\n{'=' * 60}")
    click.echo(f"Connector: {resolved_display_name}")
    click.echo(f"Path:      {file_path}")
    click.echo(f"{'=' * 60}")
    click.echo(
        "\nThe connector now appears as a 'Custom' tile in Add Data "
        "(under Community connectors)."
    )


def _workspace_object_exists(workspace_client, path: str) -> bool:
    """Return True if a workspace object exists at ``path``."""
    try:
        workspace_client.workspace.get_status(path)
        return True
    except Exception as e:
        if "RESOURCE_DOES_NOT_EXIST" in str(e) or "does not exist" in str(e).lower():
            return False
        raise click.ClickException(f"Failed to check {path}: {e}")


@main.command("unpublish")
@click.argument("source_name")
@click.option(
    "--display-name",
    "-d",
    "display_name",
    default=None,
    help="User-facing name of the connector to remove (the <name>.connector.json "
    "filename). Defaults to the spec's display_name, then the source name — must "
    "match what was used at publish time.",
)
@click.option(
    "--spec",
    "-s",
    "spec_path",
    default=None,
    help="Optional: local path to connector_spec.yaml, or a GitHub repo URL. Only "
    "used to resolve the display name when --display-name is not given.",
)
@click.option(
    "--yes",
    "-y",
    "assume_yes",
    is_flag=True,
    default=False,
    help="Skip the confirmation prompt.",
)
@click.pass_context
def unpublish(
    ctx: click.Context,
    source_name: str,
    display_name: Optional[str],
    spec_path: Optional[str],
    assume_yes: bool,
):
    """
    Remove a published community connector from your workspace.

    SOURCE_NAME is the name of the connector source (e.g., 'github', 'stripe').

    Deletes the ``.connector.json`` file that ``publish`` wrote at
    ``/Users/<you>/.community-connectors/<display_name>.connector.json``, so the
    connector no longer appears as a "Custom" tile in Add Data. The display name
    is resolved the same way as ``publish``; errors if no matching connector is
    found.

    \b
    Example:
        community-connector unpublish github
        community-connector unpublish github -d "My GitHub" --yes
    """
    debug = ctx.obj.get("debug", False)

    # Only load the spec to resolve the display name; skip it when --display-name
    # is supplied so unpublish works without repo access.
    connector_spec = None if display_name else _load_connector_spec(source_name, spec_path)
    resolved_display_name = _resolve_display_name(display_name, connector_spec, source_name)

    workspace_client = _make_workspace_client()
    current_user = workspace_client.current_user.me()
    dir_path = f"/Users/{current_user.user_name}/{COMMUNITY_CONNECTORS_DIR_NAME}"
    file_path = f"{dir_path}/{resolved_display_name}{COMMUNITY_CONNECTOR_EXTENSION}"

    if not _workspace_object_exists(workspace_client, file_path):
        raise click.ClickException(
            f"No published connector found at {file_path}. "
            "Check the display name (use --display-name if it differs from the source name)."
        )

    if not assume_yes:
        click.confirm(f"Delete published connector at {file_path}?", abort=True)

    click.echo(f"Removing connector: {file_path}")
    try:
        workspace_client.workspace.delete(path=file_path)
    except Exception as e:
        if debug:
            click.echo(f"\n[DEBUG] Full exception: {traceback.format_exc()}", err=True)
        raise click.ClickException(f"Failed to delete {file_path}: {e}")
    click.echo("  ✓ Unpublished!")


if __name__ == "__main__":
    main()  # pylint: disable=no-value-for-parameter

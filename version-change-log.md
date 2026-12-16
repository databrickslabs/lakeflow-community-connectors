# `lakeflow-community-connectors` framework version history

Newest releases first. Versions match `version` in the root `pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- `parse_value` decodes `BinaryType` strings strictly: standard base64 (ignoring only whitespace), then base64url, then hex, then UTF-8. Lenient decoding dropped characters outside the alphabet, so base64url values such as `-_-_AQID` came back as the wrong bytes. A string valid in more than one encoding still decodes as standard base64, as before.
- `parse_value` converts `IntegerType`/`LongType` values without going through `float`. Integral strings such as `"12.0"` or `"1e3"` still convert, large ones such as `"9007199254740993.0"` keep every digit, and values with a fractional part (`"3.7"`, `3.9`) raise instead of being truncated.

### Compatibility
- Connectors need no change. Values the previous conversion corrupted now convert correctly or raise a conversion error; all other values are unchanged.
- Requires Python `>=3.10`.

### Upgrade instructions
- No action required.

### Rollback
- Safe. Downgrading brings back the silent truncation and the base64url corruption.

### References
- PR: TBD

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.

### Compatibility
- Requires Python `>=3.10`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295

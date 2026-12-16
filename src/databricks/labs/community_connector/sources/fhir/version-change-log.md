# `fhir` connector version history

Newest releases first. Versions match `version` in `sources/fhir/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework's data-loss fixes (framework 0.2.0): snapshot batch reads follow `read_table` offsets instead of reading only the first page, micro-batch replay no longer leaves a gap, and binary and integer values are no longer silently corrupted.

### Compatibility
- No configuration change. Integer values with a fractional part now fail the read instead of being stored truncated.

### Upgrade instructions
- No action required. To repair rows ingested with corrupted values, run a full refresh of the affected tables.

### Rollback
- Safe. Downgrading brings back the framework issues listed above.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/387

## 0.1.0 — 2026-11-03 - INITIAL

### Changes
- First version published as a prebuilt wheel under `wheelhouse/`.
- **Source:** FHIR R4.
- **Connection:** SMART backend services (JWT assertion), a client secret, or none.
- **Tables:** one table per FHIR resource type; 14 resource types by default (`Patient`, `Observation`, `Condition`, `Encounter`, `Procedure`, `MedicationRequest`, `DiagnosticReport`, `AllergyIntolerance`, `Immunization`, `Coverage`, `CarePlan`, `Goal`, `Device` and `DocumentReference`), configurable with `resource_types`.
- **Ingestion types used:** `cdc`.

### Compatibility
- Requires framework `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- None.

### Rollback
- Not applicable.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/295

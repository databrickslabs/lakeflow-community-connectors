# `fhir` connector version history

Newest releases first. Versions match `version` in `sources/fhir/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-12-17 - PATCH

### Changes
- The generated Spark source can be registered without serializing the driver's Spark session.
- The generated reader supports the optional AvailableNow hook. This connector keeps its existing trigger behavior.

### Compatibility
- All tables retain their existing schemas and offsets. Requires `lakeflow-community-connectors>=0.1.0`.

### Upgrade instructions
- No action required.

### Rollback
- Downgrading to 0.1.1 is safe for existing tables and restores the previous generated Spark registration code.

### References
- PR: https://github.com/databrickslabs/lakeflow-community-connectors/pull/339

## 0.1.1 — 2026-12-16 - PATCH

### Changes
- Picks up the framework's data-loss fixes (framework 0.2.0): micro-batch replay no longer leaves a gap, the delete stream always reads deletes, and binary and large integer values are no longer corrupted.

### Compatibility
- No configuration change.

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

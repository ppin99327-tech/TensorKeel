# Architecture and extension guide

The primary interface is a tenant-scoped job API. Trusted Workers own
physical devices; their application-level allocation or experimentally
isolated child processes are not virtual CUDA devices. PostgreSQL is the
durable system of record for connected operation. The offline lab uses
SQLite only as a development reference. The supported paths are explicit,
not transparent arbitrary CUDA-container execution.

```mermaid
flowchart TD
  client[Tenant client / REST API] --> gateway[Gateway / authenticated API]
  ui[Four-language operations UI] --> gateway
  observer[Scoped hardware observer] --> gateway
  gateway --> hub[Hub / governance, placement, leases and receipts]
  hub <--> pg[(PostgreSQL durable ledger)]
  hub <--> result[(Immutable external result store)]
  worker[Trusted Worker / exclusive physical device] <--> hub
  worker --> batch[Supported workload / logical quota / optional child slices]
  batch --> device[CPU reference or whole NVIDIA GPU]
  gateway --> monitor[Metrics / private monitoring]
  controller[Reviewed operator / model and serving controller] --> gateway
  controller --> kube[Private Kubernetes control plane]
  kube --> worker
```

Tenant clients cannot create arbitrary GPU contexts through this API.
Storage has its own authorization and integrity boundary. Observers are
scoped to specific targets. Worker leases are fenced by ledger state,
not simply by process health; stale or lost Workers must not commit.
Server-side TLS/authentication and actual CNI isolation are separate
deployment conditions.

## Locate the subsystem

| Change | Starting points and contracts |
|---|---|
| Public HTTP/API | `gateway.py`, `server.py`, `api_contract.py`, `openapi.json`, [API](api.md) |
| Admission, queue fairness, state and receipts | `hub.py`, `broker.py`, `planner.py`, `pgstore.py` |
| Backend execution | `worker.py`, `inference.py`, `software_slices.py`, `slice_executor.py`; [slices](software-slices.md) |
| Serving/model lifecycle | `serving_plane.py`, `serving_engines.py`, `serving_runtime.py`, `serving_controller.py`, `model_install.py`; [serving lifecycle](serving-lifecycle.md) |
| Faults, capacity, recovery | `faults.py`, `resilience_plan.py`, `resilience_runtime.py`, `hardware_observer.py`, `pg_disaster.py` |
| Immutable results | `storage.py`, [S3 acceptance](s3-acceptance.md), [PG recovery](pg-logical-recovery.md) |
| Cluster delivery | `deploy/pool.py`, `deploy/ha.py`, `deploy/helm_values.py`, `charts/gpu-fabric` |
| UI/API operations | `ui/`, [network and model console](network-model-console.md) |
| Distribution and release | `package_source.py`, `repository_check.py`, `verify_release.py`, [source release](source-release.md) |

## Extension rules

**Backend or model profile.** Define bounded input validation, resource
estimation, deterministic retry eligibility, timeout and output contract.
Add explicit compatible Worker profile and trust-domain inventory. Test
unsupported profile, payload size, stale assignment, cancellation,
failure and successful receipt. Never introduce arbitrary script
execution or reuse one device across mutually untrusted contexts.
Separately measure the real model/driver/runtime and assess applicable
licenses. New GPU backend support must be advertised only after acceptance.

**Scheduling and quota.** Keep tenant and organization authorization,
queue bounds, lease reservation/expiry and atomic fencing. Preserve
PostgreSQL transaction behavior as well as the reference path. Test
idempotent concurrent submissions, mismatched keys, stale leases,
independent fault domains, and duplicate hardware events. All capacity
estimates are advisory until real calibration.

**Storage.** Extend the immutable result-store contract without
weakening content digest, identity or tenant boundaries. Exercise
success, unavailable backend, integrity failure, restart, duplicate
write and recovery. A store's API availability is not proof of durable
replication or backup quality.

**Identity and control.** Do not elevate tenant access through dashboard
or operator routes. Add positive and negative role tests, qualified
identity and credential rotation tests, and explicit audit behavior.
For serving changes, preserve serialized durable gate, reviewed target
identity and external-apply intent; uncertain side effects require
reconciliation rather than automatic repeated execution.

## API and version changes

The OpenAPI document describes the versioned HTTP envelope, not every
nested model semantic. Generate it from its source instead of editing the
output by hand; run contract regression checks. Treat authenticated role,
receipt/idempotency, response meaning, limits and error classifications as
compatibility requirements. Prefer old-reader-compatible additive
changes; when changing immutable fields, ledger schema or interpretation,
document a distinct migration plan and test old/new access and rollback.
Do not edit durable policy fingerprints or guards by hand. A source
preview is not a promise of full backward compatibility.

Record releases with a version, exact source/checksum, date, behavior and
migration notes, validation scope and known limitations. Follow
[deploy](deploy.md) for compatible chart changes and
[upgrade](upgrade.md) for the historical offline SQLite handoff only.
PostgreSQL live migrations and rollback need specific, reviewed testing.
Restoring older database state can lose accepted work or duplicate
execution. Test recovery in an isolated environment and verify preserved
receipts, idempotency and fencing. Never present a restored Helm revision
as proof of restored database state.

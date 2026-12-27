# Resource accounting: exact ledger counts, configured-rate estimates and limits

The privileged, read-only gateway endpoint:

```http
GET /admin/resource-accounting
Authorization: Bearer <existing admin or operator token>
```

Tenant, viewer, worker and metrics credentials cannot access combined
accounting across tenants. Existing tenant usage endpoints remain scoped to
that tenant. This response contains business-sensitive aggregate tenant/model
identifiers and must not be exported outside the approved organization.
The endpoint does not return prompts, job/result IDs, model endpoint URLs,
credentials, lease/session IDs or raw job results. It schedules no work,
changes no metering or pricing policy, and invokes no external service.
Normal Hub transaction reaping (already part of read paths) still applies.

## What is available

| Category | Static Worker ledger | Managed serving ledger |
|---|---|---|
| Dimensions | UTC submission day × tenant × profile × last/current Worker | UTC submission day × tenant × model alias × replica |
| Count | Exact retained ledger records; one job per identity | Exact admitted receipt records; one receipt per identity |
| Cost | Known subset of configured CNY/hour rate × attributed accepted worker wall seconds; not invoice | Null; no reviewed price/allocated resource seconds |
| Unknowns | Unpriced settled jobs; lost attempts separately counted; initial worker of lost/retried attempt not attributable | Uncertain, running, pending, rejected, reconciled; charged tokens may include reservation |
| SLA | Terminal configured-target job count, met count and fraction; excludes cancellation; open overdue jobs shown separately | Absent per-receipt target; attainment null; successful wall timing samples and mean |
| GPU | Current session-bound worker/physical-ID sample, reported utilization, total/free memory, configured worker rate; no historical device cost | Replica is not a device; physical GPU ID and cost unknown |
| Capacity | Existing /admin/ops-overview, /admin/enterprise-planning, /admin/capacity-plan | Existing separate serving forecast and operator-measured replica scenario |

Both ledgers have separate timestamps; no claim of an atomic cross-plane
snapshot. At most 512 groups per plane are returned. The independent ledger
record count, grouped record count and coverage flag indicate omissions.
Do not sum incomplete groups as a full total. UTC submission day is not a
billable settlement period. An expired/failed/lost job can miss its target;
a cancelled job is not a terminal SLA observation. The known configured-rate
cost estimate is null when no settled job has known pricing, not zero. A CPU
fixture has zero ledger cost by convention, not free real infrastructure. A
known partial amount excludes unknown attempts/unpriced jobs and must not be
used as total cost. Neither idle costs nor energy, storage, network, labor,
license or commercial billing charges are recorded.

The device section checks session identity, current reported UUID and freshness
before returning numerical telemetry. Stale, missing or mismatched telemetry
is null (not zero utilization). A Worker may now report a different physical
UUID than it used for a completed job. Historical per-GPU cost cannot be derived
from a current UUID, a Worker name, a serving replica name or a model alias.
Only worker-reported telemetry is available, potentially synthetic; no
independent DCGM/hardware attestation or time-weighted utilization is asserted.
Engine-reported successful tokens are distinct from quota charged tokens; wall
times from concurrent requests must not be summed as GPU time.

## Planning closed loop, not guaranteed savings

1. Compare scoped ledger demand and target attainment, taking coverage and
   unknowns into account; check current telemetry separately.
2. Inspect measured performance and route decisions via /admin/performance
   and /admin/decisions (empirical worker samples, no GPU hardware benchmark).
3. Use /admin/enterprise-planning and /admin/capacity-plan with reviewed,
   recent same-workload throughput and P90 data; missing/insufficient/stale
   evidence cannot produce a capacity recommendation.
4. Re-measure after an independently authorized change. Do not infer
   savings from synthetic data, configured-rate arithmetic, quota counts or
   a capacity scenario.

Physical historical GPU cost, time-weighted utilization, provider billing
reconciliation, model-serving allocated resource cost, physical GPU count
recommendations and actual savings remain unverified/missing. They require
prospective durable hardware identity/runtime accounting and independently
qualified measurements. No schema migration or retroactive inference is
introduced by this endpoint.

## Local acceptance

```sh
python3 -m unittest discover -s tests -p test_resource_accounting.py -v
python3 -m unittest discover -s tests -p test_api_contract.py -v
python3 -m unittest discover -s tests -p test_enterprise_ops*.py -v
```

Actual loopback HTTP and in-memory SQLite fixtures exercise per-tenant and
per-model/replica aggregation, explicit unknown cost, retry and receipt
idempotency, rejected tenant roles, freshness, dynamic UUID reassignment,
bounded group coverage, SLA outcomes and failure on invalid numeric evidence.
GPU samples/rates and engine responses are synthetic fixtures. These tests do
not validate PostgreSQL in a production container, real GPU metering, actual
model inference, production SLA, or a reduction in financial expenditure.

### Real PostgreSQL compatibility

The optional real-ledger HTTP regression requires an **explicit disposable**
PostgreSQL DSN; absent DSN is the only skip. Invalid DSNs, initialization or
query errors fail rather than skip. Run against each supported major version,
using a dedicated non-production test instance:

```sh
GPU_FABRIC_TEST_PG_DSN='<disposable test DSN>' \
  python3 -m unittest discover -s tests -p test_pg_resource_accounting.py -v
```

The fixture creates independent temporary schemas, exercises empty ledgers and
the defensive zero-Worker observation path, verifies exact integral aggregates
and finite/null amounts, unassigned Worker/replica groups, explicit NULL-first
group ordering on both databases, partial-group coverage, multiple tenants and
RBAC through actual loopback gateway HTTP. Trusted fixture GPU identity, device
utilization, worker rate and engine responses are synthetic; PostgreSQL
transactions and HTTP requests are actual. A new report is not an invoice or
an independent hardware measurement.

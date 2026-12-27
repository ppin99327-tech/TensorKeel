# Enterprise operations: read-only planning, diagnostics and migration checks

These tools support operator decisions, not automated deployment, capacity
purchases, live migration or GPU hardware/access certification. Static Worker
slots, serving replicas, jobs, requests and tokens remain distinct units. A
worker/replica count is not a physical GPU count.

## Capacity and demand observations

The existing static Worker overview provides configured/online/available counts,
queue pressure, fault and maintenance priorities, and the recent net queue
trend. The new quality report preserves the median pairwise slope and adds at
most five rolling one-point holdouts (mean absolute error in jobs) plus observed
slope quartiles. At least ten timely samples with unchanged online capacity,
no material gaps and current queue consistency are needed. `moderate` or `low`
means empirical observation quality, **not** a calibrated probability or
confidence interval. Forecast unavailable is explicit, not zero demand.

Serving observations use the dedicated ledger and replica health snapshots, never
merge them with static jobs. Daily aggregate receipts are checked against the
bounded recent receipt list. Only complete, untruncated current-day coverage,
a full recent 15-minute window, at least ten requests and recent activity admit
a rate estimate. Three observed five-minute buckets supply a simple median-slope
next-15-minute trend. These are admitted ledger attempts, not rejected-before-
ledger client demand or an engine throughput benchmark. Recent completed receipt
wall/TTFT/TPOT p90 values require at least ten measured samples; truncated
samples cannot become a load forecast. A day rollover, incomplete coverage or
stale window leaves the forecast unavailable.

### Reviewed demand/SLA scenario

To estimate **operating workers or serving replicas**, provide your measured
same-workload throughput per unit, measured p90 latency, sample count and time,
explicit demand per minute, end-to-end p90 target and reserve fraction. Do not
enter vendor peak FLOPS, theoretical token throughput or arbitrary GPU sizing.
Without at least 20 samples, seven-day freshness, configured units and measured
p90 within the objective, required units is null. The calculation is
`ceil(demand_per_minute / (measured_per_unit_per_minute * (1-reserve)))`;
it is a steady-state assumption, not a latency, fairness or physical-memory
guarantee. The unit total is bounded by the 128-unit design target. Additional
workload/multi-profile capacity must be measured rather than adding overlapping
shared worker counts. Fault-domain capacity reports the minimum surviving
available units after a largest single node/rack/power-domain failure; missing
reviewed labels yield unknown. It does not perform failure injection.

Example illustrative scenario (all measurements are operator supplied, not
actual benchmark evidence):

```json
{
  "pool": "static", "profile": "matmul",
  "demand_per_minute": 100, "sla_p90_seconds": 5, "reserve_fraction": 0.2,
  "benchmark": {
    "profile": "matmul", "scope": "operator_measured",
    "sample_count": 30, "observed_at": 1800000000,
    "per_unit_per_minute": 50, "p90_seconds": 2
  },
  "price": {"currency": "USD", "per_unit_hour": 2, "billable_hours": 10}
}
```

The `observed_at` above is illustrative; replace it with the actual measurement
Unix timestamp. For serving set `pool` to `serving` and `profile` to the reviewed
model alias. Optional serving `topology` maps each selected replica ID to its
reviewed `{node,rack,power}` labels. Static topology comes only from Worker
configuration; serving topology is never inferred from endpoints or aliases.
Results expose fault-domain surviving counts and shortfall, not topology labels.
Price planning is optional, operator-supplied unit/hour pricing and billing
hours; no live price lookup, purchasing decision or storage/network overhead
is implied. Actual GPU count recommendation remains null.

## Redacted diagnostic package

`diagnostic_snapshot()` selects a fixed aggregate allowlist from already
available observations. It contains worker/state/profile/node counts, queue
forecast quality, database mode, serving replica counts, aggregate ledger
usage/state counts and sample latency metrics. It contains **no** raw Worker,
node, tenant, model, receipt or endpoint identifiers, requests/prompts/results,
IP addresses, key environment references, token digests, credentials, raw error
messages, command output, logs or configuration values. Unknown state labels
are mapped to fixed `other`; no arbitrary string values can be archived.

Create a private, non-overwriting JSON+SHA-256 manifest ZIP from reviewed local
snapshot files (the raw input files are not included):

```sh
python3 enterprise_ops.py plan --summary summary.json --history history.json \
  --serving serving-status.json --scenario scenario.json
python3 enterprise_ops.py diagnostic --summary summary.json --history history.json \
  --serving serving-status.json --output new-redacted-diagnostic.zip
```

Omit `--serving` or `--scenario` when absent. `--now` is for reproducible fixture
review only; use the default actual timestamp for operator work. The generated
ZIP has mode 0600, only `diagnostic.json` and `sha256.json`, a strict content
cap and no upload behavior. The manifest proves internal file consistency, not
publisher/authentication/forensic attestation. Review even aggregate business
metrics before transmitting them outside the approved organization.

## Static configuration validation and migration review

```sh
python3 enterprise_ops.py validate-config --cluster cluster.example.json \
  --serving deploy/serving-config.example.json
python3 enterprise_ops.py migration-check --previous old-cluster.json \
  --candidate new-cluster.json --previous-serving old-serving.json \
  --candidate-serving new-serving.json
```

Checks are structural only: bounded cluster, tenants, organizations, named
credential references/uniqueness, profile references, worker identity and
physical UUID conflicts, allowed auto-pools and slice owners, optional serving
registry policy and approved private endpoint shape. Inline credential fields
and simulation-only runtime configuration are refused. Validation invokes no
credentials, model tokenizer, network engine, database or driver. It does not
certify startup, schema compatibility, connectivity, license compliance or
complete runtime policy. Changes are counted by reviewed sections and entities,
without printing old/new values or secret references. Because current Hub and
serving policy hashes fence incompatible configuration, even one valid change
requires a separate reviewed backup/drain/staged migration/rollback plan; the
checker never recommends live reload or modifies any state.

## Verification scope

```sh
python3 -m unittest discover -s tests -p test_enterprise_ops.py -v
```

Tests exercise actual CLI execution and ZIP integrity/private permissions,
redaction of injected model/tenant/token/IP/prompt markers, queue holdout,
complete versus truncated serving observation, explicit unit planning/SLA/
reserve/cost, missing fault-domain labels, rejected invalid scenarios and
config migration review. The existing Hub API exposes read-only operator views
and explicit admin scenario review; no real GPU execution or benchmark data is
created by these tools.

### Audited support export and failure triage

An authenticated **admin or operator** can POST an empty JSON object to
`/admin/diagnostic-export`. Viewers and all tenant, Worker, metrics and
observer principals are denied. The response is a bounded JSON envelope:
`schema: tk-support-export-v1`, `scope: AGGREGATE_ONLY_NO_CUSTOMER_RECORDS`,
`diagnostic`, `triage`, and `sha256`. The digest covers canonical JSON
of the envelope excluding `sha256` (sorted keys, compact separators, ASCII
escaping, no newline). This is an integrity hash, not a signature.
The gateway commits an audit event with authenticated actor, digest and
timestamp before returning export bytes. Audit or snapshot failures return
503 without a partial export. A reconnect may create a second audit event;
an export audit is not proof that the client received its response.

The support export omits serving usage-token totals, receipt states and
latency measures present in the ordinary internal diagnostic summary.
No customer records, names, credentials, endpoints, request text, logs,
configuration values, or arbitrary fault messages are included.
Aggregate counts can still be sensitive business information; review before
sharing externally. No external upload is performed.

A bounded list of fixed `code`, `severity`, `count`, `next_step` and
`runbook` entries guides operators: physical faults and uncertain serving
receipts are critical; disconnected Workers, queues without available Workers
and unhealthy serving replicas are warnings; maintenance and insufficient
forecast coverage are informational. These are observations, not root-cause
claims. They recommend the existing guarded workflows; they never clear
faults, retry uncertain execution, or change capacity.

### Last-known-good identity and rollback preview

After successful **runtime** acceptance and operator review of the exact
configuration files, record the validated local fingerprint in the approved
change record:

    python3 enterprise_ops.py config-fingerprint --cluster approved-cluster.json

Include `--serving approved-serving.json` when serving is enabled.
The fingerprint covers canonical values of both configs, not file formatting.
This command alone does not establish a last-known-good state. Store the files
privately using deployment tooling and record the hash only after independent
acceptance. Preview a rollback without modifying files or the live cluster:

    python3 enterprise_ops.py rollback-check --current deployed-cluster.json \
      --last-good approved-cluster.json --expected-last-good-sha256 <recorded_sha256>

Include `--current-serving` and `--last-good-serving` when applicable.
Hash mismatch or static validation failure exits nonzero and blocks approval;
a matching hash only identifies the prior reviewed inputs. Any differing
configuration still requires coordinated backup, drain, reviewed database
migration/restore and staged acceptance. The tool intentionally never changes
the runtime policy hash, applies configuration, restarts, copies secrets, or
claims rollback success. No unattended rollback of a multi-Hub database is
safe on the strength of a local hash alone; follow the documented disaster
recovery procedure.


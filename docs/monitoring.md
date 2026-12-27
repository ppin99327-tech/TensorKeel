# Monitoring and incident response (0.32)

Use a private HTTPS endpoint for **each Hub replica**, not a load-balancer
address. Install Prometheus separately; TensorKeel does not ship or license the
Prometheus binaries. The example uses a distinct metrics-only bearer token,
mounted as a private file in Prometheus. Configure `metrics_token_env` (or the
equivalent provisioned credential file) in every Hub; never use an admin or
tenant token. Mount a trusted CA and use DNS SANs matching each target. For
mutual TLS mount a client certificate/key and configure `tls_config.cert_file`
and `key_file`. Restrict network access to the monitoring namespace and protect
Prometheus/Alertmanager APIs. Replace placeholder hostnames and paths before
use. No secret values should be committed to source control. Inventory or
workload identifiers, tenant IDs, customer prompts, token values and detailed
fault payloads are not exposed by these metrics.

- `deploy/monitoring/prometheus.example.yml`: example private scrape config.
- `gpu-fabric.rules.yml`: shared gauge recording rules and alert rules; copy
  alongside deployed config. `rules.test.yml`: deterministic rule test.
- `gpu_fabric:cluster_*` values are **max across currently successful Hub
  scrapes** of the same shared ledger. Do not sum shared gauges. Small differences
  between scrape timestamps are expected; max is deliberately conservative.
  Never replace missing values with zero. Each cluster label must uniquely
  identify a distinct ledger. `available_workers` counts idle eligible slots,
  not free GPU memory or predicted throughput; a busy slot can be healthy.
- Counters are per Hub process; use sum by cluster of increase/rate, not max,
  and allow for reset on restart. Recent terminal-job metrics are 15-minute
  rolling gauges over persisted job end times, not lifetime counters.
- Alert thresholds are operational defaults, not guaranteed SLAs. Adjust queue
  timing to tenant policies; queue expiry and overdue active jobs supplement
  age-based alerts. Route warnings/criticals to a separately configured private
  Alertmanager, configure silences for approved maintenance, and test actual
  delivery before relying on paging.

| Alert | Operator action |
|---|---|
| HubDown / ClusterUnobserved / TargetsMissing / MetricsIncomplete | Check target list, TLS trust, credential rotation, Hub readiness and primary DB. No scrape is not proof of zero capacity. |
| CriticalFault / WarningFault / Quarantined | Review incident in operator console; isolate affected failure domain and verify inspection and old process termination before recovery. |
| CapacityLoss / QueueStall / QueueExpiry / OverdueJobs | Check maintenance, telemetry freshness, trust domain, profile supply, queue policy and demand. Add capacity or reduce admission deliberately. |
| UnknownJobs / PgAmbiguousCommit | Reconcile idempotency keys and external effects with the caller before retry. Do not replay unknown work automatically. |
| JobFailures / IngressPressure | Inspect bounded errors, backend status and client retry storms; tune capacity only after investigation. |

The 0.32 additive index jobs(status,ended) keeps the terminal-window query
indexed. For large existing PostgreSQL ledgers pre-create the same index during
an approved migration window using DBA-reviewed concurrent index creation;
do not rely on startup DDL during peak workloads. SQLite is for development;
rollback across an index catalog change needs a validated snapshot or explicit
migration, not an older binary on an unsupported catalog.

## Verification
Download the official [Prometheus v3.17.0 release](https://github.com/prometheus/prometheus/releases/tag/v3.17.0)
linux-amd64 archive and verify SHA256
`9a73a05033c76ccec9dba2285eabdd897d347186908fa79417356f915fdb9427`
before extracting. Run `promtool check rules deploy/monitoring/gpu-fabric.rules.yml`,
`promtool test rules deploy/monitoring/rules.test.yml`, and
`promtool check config --syntax-only deploy/monitoring/prometheus.example.yml`.
With a disposable isolated PostgreSQL DSN supplied by environment variable
`GPU_FABRIC_TEST_PG_DSN`, run
`python monitoring_lab.py --tool-dir /path/to/verified/tools --confirm-disposable-pg`.
The lab stands up two independent Gateway processes with a temporary trusted
TLS certificate and real Prometheus on loopback, one isolated database schema,
and a synthetic normalized node fault. No real hardware or external alert
destination is used. Delete temporary data and credentials after use.
Official [configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/)
and [rule test](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/) references.

## Normalized hardware observation provenance (RC)

The read-only adapter `hardware_observer.py` does not establish that a sensor
reading is real. The operator must supply an authorized independent DCGM,
EDAC, node monitoring or BMC-derived snapshot, and configure a scoped
`hardware_observers` principal. This adapter verifies structure, provenance
declaration and freshness before sending; it does **not** verify a signature,
sensor identity, prior/current counter source continuity or the collector's
clock. Do not send demonstration fixtures against a live ledger.

Offline preview remains supported with a legacy or explicitly fixture-labeled
snapshot; both labels appear in every event detail. For site submission,
an operator-reviewed adapter must create a new stable observation ID
for each observation, declare `provenance` and set its source timestamp in
Unix seconds (not file mtime or time of submission), for example:

    {
      "node": "node-a",
      "observation_id": "monitor-run-a-0001",
      "provenance": {
        "kind": "site-monitor",
        "collector": "approved-site-adapter",
        "observed_at": 1893456000
      },
      "gpus": [
        {
          "uuid": "GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
          "temperature_c": 87,
          "warning_threshold_c": 85
        }
      ]
    }

This is a schema illustration, not a current sensor reading; it will be rejected
as stale or future if used as-is. Snapshot limit 256 KiB; GPU rows <=128,
PSU rows <=64. Fields are strictly normalized, unknown or duplicate keys,
malformed rows, nonfinite/out-of-range metrics, missing counter pairs and
repeated GPU UUIDs are errors rather than partial health evidence. Raw
Redfish/DCGM documents need an explicit site-specific translation, not
direct submission. Counter resets do not indicate new ECC/EDAC events.

    python hardware_observer.py --snapshot reviewed-snapshot.json
    # Only a real, fresh, operator-authorized site-monitor snapshot:
    python hardware_observer.py --snapshot reviewed-snapshot.json --send-to https://private-hub.example.invalid

Submission refuses unmarked/fixture snapshots and timestamps more than 300s
old or 30s ahead (requires synchronized clocks), and rechecks freshness on each
event. `--host-meminfo` is an offline local preview only, not evidence about a
remote node. The existing Hub stores self-reported collector/time in detail
and authenticated principal in source, and retains existing scoped admission
and event-ID replay protections. These are **client-side** guardrails:
direct API clients can still send other detail formats under their scoped
credentials. They do not provide server-enforced attestation or alert delivery
guarantees. If submission is partially interrupted, reconcile the incident
receipts with the operator before collecting a new snapshot. Absence of an
emitted event is not positive evidence that hardware is healthy.

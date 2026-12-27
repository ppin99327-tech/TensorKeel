> Latest frozen R13 reference acceptance: [current release notes](rc2-release-notes.md). One and two actual RTX A6000 cards passed bounded CUDA/software-slice/Worker/NCCL reference checks. This guide remains the procedure for the separate remaining physical-scale and production gates.

# Physical GPU acceptance — operator-controlled lab only

## Prerequisites / evidence
A disposable, isolated Kubernetes cluster on legally licensed NVIDIA data-center GPUs, current vetted driver/runtime images, no HAMi/MPS/MIG/time-slicing, and independent device reports collected on each physical host with `python3 deploy/collect_node.py --node NODE`. Verify Kubernetes device plugin and labels match actual whole-card assignment. Collect BMC/PSU/EDAC/DCGM, primary DB, object store and network health separately using the site's authorized tooling; never infer power or ECC cause solely from a heartbeat timeout. Record exact GPU SKU, architecture, UUID, firmware/driver/runtime, node/rack/power domain, storage topology, software version and signed license review. Candidate data-center SKU classes to qualify: A10, L4, L40/L40S, A100, H100/H200, B200 or other approved models. This is a proposed matrix, not a tested support claim. Validate each actual model and driver image combination.

Assemble host reports in `{"nodes":[host_report_1,...]}` (not simulation examples). Default command does a read-only inventory/health cross-check; all expected physical UUIDs, model, memory, host, ready state and fresh telemetry must match, with no synthetic fixture markers:
```sh
python3 gpu_acceptance.py --hub https://test-hub.example --ca approved-ca.pem --inventory lab-hosts.json --expected 128
```
Use separate admin/tenant tokens in env GF_ACCEPT_ADMIN / GF_ACCEPT_TENANT. Explicit isolated-lab attestation enables bounded real reference jobs:
```sh
python3 gpu_acceptance.py --hub https://test-hub.example --ca approved-ca.pem --inventory lab-hosts.json --expected 128 --execute --confirm-isolated-test-cluster --rounds 8 --concurrency 64
```
It validates CPU-checkable 16×16 CUDA matmul results, records latency and compares per-worker daily completion deltas. Aggregate jobs alone cannot demonstrate 128-card participation; require every worker to show a positive delta and sum equal successful reference jobs, with no competing work or day change. Unresolved requests stop new submissions; their physical state is not assumed. Use the run ID and idempotency identifiers to resolve ambiguity. Counters/telemetry are not cryptographic attestation or evidence of hardware isolation, and small matmul is not GPU saturation/LLM throughput. Do not execute against production.

For the strict static whole-card device plugin and Pod correlation on a disposable cluster, see [Kubernetes GPU gate](kube-gpu-gate.md).

## Capacity and fault matrix
Use 1/2/4/8/16/32/64/128 physical GPU scales; include mixed approved model profiles only if measured in that exact configuration. Capture CPU/GPU workload-specific performance separately and agree P95/throughput limits with the deployment owner before tests. 128 nominal cards on 16×8 servers provide 120 after one host loss, 112 after two; to guarantee 128 surviving same-profile cards under these faults would need at least 136/144 capacity in independent failure domains (other power/rack losses may require more).

Perform faults only in a disposable lab, under site operator authorization and safety procedures. The harness does **not** trigger any hardware, BMC, power, network, or storage fault. Prefer authorized lab fault simulators or controlled maintenance; do not pull live equipment, manipulate production or induce harmful hardware faults.

| Scenario | Operator lab exercise | Evidence / pass criterion |
|---|---|---|
| Single card | Approved GPU error fixture / isolate one test card | Scoped event matches UUID, new admission stops, old active lease receipt fenced; unaffected cards complete |
| Multiple GPUs | Isolate two or more distinct test cards across nodes | No double attribution; remaining pool count exact; no lost receipt accepted |
| Whole host | Controlled stop test Worker/host, one 8-card node | 8-card unavailable, other 120 eligible of 128; no ambiguous inference replay; independent observer cause only if measured |
| ECC GPU / DIMM | Use authorized vendor diagnostic or test event fixture, no unsafe physical fault | GPU ECC vs host EDAC scope correctly isolated; warning vs critical behavior verified |
| PSU/PDUs/power domain | Operator-controlled redundant lab power failover or safe event simulator | Known affected domain only; N+1 calculated; no unauthorized automatic reset |
| Rack / network partition | Controlled isolated lab network condition | Node/rack admission stops; old leases rejected on return; distinguish missing heartbeat from physical link/power evidence |
| Hub replica / DB primary | Stop one test Hub or operator approved isolated PG switchover | Same lease and idempotency key accepted only once; actual failover time measured; do not replay ambiguous commit |
| DB/storage outage | Stop disposable backend or isolate test object path | Existing ledger/refs remain consistent; no successful receipt with missing object; read fails closed |
| DR restore | Backup complete DB + referenced objects; restore separate isolated site, fence original | Checksums verify; unknown jobs never silently replay; explicit promotion; measure observed RPO/RTO |
| Recovery | Verify hardware repair and old process stopped, operator clears specific incidents | Fresh registration with a new session UUID; exact pre-quarantine session permanently rejected on every Hub, no auto-unquarantine with open critical incident; audit actor/time/reason |

Report test timestamp, environment, actual fault evidence or simulator label, before/after eligible per profile, expected vs observed, accepted/unknown/failed jobs, stale receipt count, workload-specific latency and recovery timeline, and sign-off owner. Zero incorrectly accepted or cross-tenant results, zero duplicate logical receipts, zero unapproved devices. RPO/RTO promises require measured repeatability and workload-owner agreement. A measured [single-card A100 application PoC](a100-single-card.md) passed on an isolated VM; no production reference, actual Kubernetes GPU deployment, or multi-card qualification is claimed.

A quarantine or operator release durably tombstones the observed worker session in the shared ledger, including older pending quarantines that still retain their session. Retrying a completed identical receipt may return an idempotent acknowledgement without new accounting; expired active endpoints cannot finish or claim work. Previously released sessions with no surviving identity cannot be retrospectively inferred. Independent old-process stop and credential rotation remain required: tombstones do not physically fence a server or prevent a still-authorized process from generating a new UUID. The two-Hub PostgreSQL regression uses synthetic GPU UUID/rate/telemetry and real CPU reference results; it checks exact billing and attempt counters for the logical fault retry, not actual device consumption or commercial billing.

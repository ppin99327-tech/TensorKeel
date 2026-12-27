# Enterprise acceptance matrix — 0.38.1 candidate
An enterprise feature being implemented is not equivalent to customer
production qualification. Status follows the actual evidence, never the
marketing name. 0.33 complete seven-job source CI passed, including 186/186 real PostgreSQL tests, 18 actual strict Calico/TLS/projected credential checks and both PG-only CPU images.

| Area | Implemented / evidence | Remaining acceptance |
|---|---|---|
| Capacity management | 1–128 device registry, scoped requests, queues, batch, fairness/cost/SLA, 128 simulated slots and 256 real PG/HTTP CPU tasks in full CI; Kubernetes evidence gate locally exercises each count 1–128 with synthetic snapshots | Physical NVIDIA scale 2/8/16/32/64/128; A100 one-card application proof only; model/GPU metrics/p95 at real saturation; not transparent vGPU |
| Isolation & tenancy | Tokens/RBAC, tenant and organization quotas, trust domains, dedicated whole card, no MPS/MIG or CUDA hooks | Customer SSO/IdP, rotated workload credentials, multi-tenant penetration testing, actual GPU card exclusivity telemetry; no hard per-tenant VRAM claims |
| Control plane HA | 3 Hubs, real PG/CNPG 3 logical nodes, tested election, bounded failover, fencing/replay refusal | Distinct physical failure domains, real service-level SLO and overload/long-duration endurance; production RTO/RPO |
| Data resilience | Authenticated PG snapshot/archive, immutable objects, actual two PG databases plus TLS S3Proxy restore with 33 checks, source connections blocked | Real production PostgreSQL PITR/WAL, S3/NFS platform, encryption at rest and independent-site recovery |
| Operations | Four-language console, queues, telemetry, cost, fault/recovery, audit, availability; full Chromium UI CI 72 combinations | Actual two-Hub TLS Prometheus scrape and alert rules validated in 0.32 (see monitoring evidence). Native DCGM/hardware Xid/ECC/power/network event integration, production Alertmanager delivery, retention and customer SLO remain |
| Upgrade/rollback | Hub and Worker staged rolling upgrade, failure rollback, capacity reservation, idempotent results and explicit unknown state on same-VM CPU cluster | Production image compatibility policy, actual GPU restart and GPU runtime lifecycle, node replacement, real production maintenance drills |
| App/model interface | Supported CPU/GPU matmul, optional vLLM HTTP adapter, local model manifest, KV telemetry; [real single-card A100](a100-single-card.md) CUDA + PG 11/11, five correct receipts | Real model/engine service topology and failure tests, multi-card workloads, performance SLA; no transparent KV/VRAM migration |
| Network and identity | 0.33 strict L3/L4 Hub/Worker ingress/egress, exact namespace+Pod pairs, TLS and projected Hub Secret; actual Kind/Calico 18/18 including negative and token update checks | Customer CNI, namespace admission/RBAC, actual Worker token lifecycle; two-Hub same-CA certificate and monitor token rotation were separately validated in a logical-node lab; external auth/SSO, customer traffic review |
| Supply chain | Pinned wheel hashes, Alpine packages, two scanned image variants; 0.33 actual PostgreSQL-only CPU HA/S3 images 0 Critical/0 High, raw SBOM and full final image layers verified | Registry image digest and signed provenance, supported official patches for dev SQLite mode, production CUDA image and all redistribution obligations |
| GitHub engineering | Source license selected Apache-2.0, README/API/Helm/test docs, full 0.33 source matrix passed (7/7) | Final rights and artifact review, license/NOTICE/FTO and explicit publication approval |
| Commercial clearance | Fail-closed signed review, no third-party patent technology intentionally copied | Legal FTO in intended markets, license permissions for specific hardware/runtime/model artifacts and production operating approvals |

Priority: (1) actual PG-only image build and scan passed; (2) actual seven-job
source matrix passed; (3) inspect measurable security and
operability gaps (network policy, exposure, TLS/cert rotation, monitoring)
and close only substantive reproducible items; (4) get qualified physical
GPU and hardware/failure domain environment; (5) legal review and decision
for public release. At 128 usable cards after losing an 8-card node, minimum
136 physical cards if failure is limited to that one node; no tested
production capacity claim. Do not assume legal clearance merely because the
source has Apache-2.0.

## 0.34 delta (local only)

The new GPU image context/scan gate, opt-in model-aware scheduler, OAuth2 introspection and multi-fault reserve planner are implemented and covered by local fixtures. Actual GPU image build/SBOM scan, external IdP, live PG/Kubernetes GPU, real vLLM throughput/P95 and physical fault drills remain acceptance gates. Previous external results apply to 0.33, not this changed code.

## 0.35 local acceptance delta

A deterministic source ZIP, isolated CPU install/version switch and rollback drill, seven-size real loopback HTTP/SQLite/POSIX reference rehearsal with synthetic device faults, and bounded live-workload benchmark client are available. The live client has only a local HTTP fixture test. No current GPU image has been built or scanned; no newly changed source has been requalified on real PostgreSQL, Kubernetes GPU, external IdP or real vLLM. Record independent hardware/driver/model evidence before quoting throughput or physical availability.

## 0.35.1 targeted local experiment

Optional development-only tail drain (off by default) observes successful lease intervals and limits deferral to the original Worker's recent completion. Stable local scenarios improve or preserve total and tenant P95 ticks, but unobserved abrupt peer slowdown regresses some metrics. No new real GPU, current PostgreSQL, physical or production validation. See [paired benchmark](dynamic-vllm-scheduling.md).

## 0.36 experimental software slice delta

Trusted application process slicing, per-tenant/card logical reservations, configuration binding, child-failure handling and static Helm/UI presentation are implemented. Actual four-child CPU/HTTP proof does not qualify real CUDA allocator limits, device isolation, vLLM, Kubernetes GPU, 128-card operation or commercial rights. See [software slices](software-slices.md). Default off; commercial mode rejects this feature.

## 0.37 local model lifecycle delta

Same-profile independent experimental model instances with static budgets, lifecycle telemetry, blocked-state cleanup and private endpoint implementation are added. Actual test-only loopback subprocesses pass; production UDS, actual vLLM/CUDA, real model residency and GPU allocator behavior are unverified. Non-streaming only; no commercial enablement. See [model slices](vllm-software-slices.md).

## 0.38.1 non-GPU release checks

See the [current qualification matrix](non-gpu-release-qualification.md).

## 0.38 local qualification delta

Heterogeneous same-card model contracts and local independent model fixtures, immutable profile config, reallocation planner and operator GPU qualification client are implemented. Local host has no qualified GPU observation. No actual GPU image/physical multi-card/real vLLM/UDS, live ownership reallocation or physical GPU fault proof. See [heterogeneous slices](heterogeneous-model-slices.md).

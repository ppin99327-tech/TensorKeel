# Current release scope — 1.0.0-rc2

See the [current technical-preview evidence and exclusions](rc2-release-notes.md). The frozen R13 implementation passed actual 1–2 NVIDIA GPU reference tests (software slices, whole-card Worker, dual Worker, standalone NCCL) and exact local non-GPU tests. Production, hard isolation, physical multi-host RDMA/128-card acceptance, current full OCI and FTO remain unqualified. The historical version-by-version evidence below is preserved; do not read it as current scope.

---

# 0.41.0 source-preview readiness

The P0 workflow and controller are executable with reviewed external prerequisites but have only local fixture/ledger acceptance. See [operations gates](p0-operations.md).

0.40.0 introduces an opt-in [enterprise serving plane](enterprise-serving.md). New GPU engines, Kubernetes deployment, native RDMA, multi-physical-node storage, current OCI and hosted CI require separate qualification.

The 0.38.3 qualification below is historical; 0.39.0 modifies source and is locally validated independently. RDMA data-plane, distributed launch and real current GPU/runtime validation remain open. See [network/model candidate qualification](network-model-console.md).

This source-only development preview contains reproducible labs and four
public-dependency inventory fixtures, not historical private run logs or actual
customer data. The following are bounded engineering observations, not SLA
or certification claims. Re-run current tests and security scans before deployment.

| Gate | Recorded engineering result | Remaining condition |
|---|---|---|
| Full source matrix | 7/7 jobs; 186/186 real PostgreSQL tests; 72 Chromium combinations | Repeat after relevant code or dependency changes |
| Capacity | 128 synthetic slots and 256 actual CPU HTTP/PG tasks with duplicate receipt checks | Actual 1–128 NVIDIA cards and real workload/performance |
| Network | Kind 1.34.3, Calico 3.32.4, 18/18 checks; TLS, actual ACL denials, one Hub projected token update | Production CNI, workload identity, namespace/RBAC and CA |
| Availability | Prior three logical-node PG primary loss, staged 3-Hub/2-Worker upgrades/rollback | Physical independent hosts, real production SLO and GPU lifecycle |
| Data | Two PG databases and TLS S3Proxy, 33 logical DR checks | Customer storage, production WAL/PITR, physical site recovery |
| Monitoring | Prometheus v3.17.0 actual TLS two-Hub scrape; 9/9 acceptance, rules/alerts | Customer delivery, hardware sensors, retention |
| CPU images | PG-only HA/S3 rebuilt with final layers free of SQLite, each 0 Critical/High, 11 Medium, 2 Low, 2 Negligible | Current re-scan, signed provenance, redistribution review; SQLite dev image retains two High findings |
| Original source | Apache-2.0; source, docs, CI and examples | Publication approval, final rights and security-reporting setup |
| Kubernetes GPU gate | Local synthetic 1–128 cardinality and negative tests; read-only live collector with optional bounded workload | Real GPU-enabled Kubernetes node/Pod, device plugin and multi-card execution |
| Single-card GPU | Actual A100 80GB PCIe, PyTorch 2.14.1+cu126, PostgreSQL 16.16; 11/11 and five CUDA receipts | Actual Kubernetes GPU lifecycle, real multi-card throughput, physical fault domains and production SLO |
| GPU/commercial | Architecture and acceptance scripts implemented; bounded CUDA application path verified | Legal FTO, runtime/model/hardware rights; production GPU execution |

All prior cluster tests used logical nodes or processes on one runner/VM, not
independent physical failure domains. CPU-only scans do not apply to future GPU
images. See [enterprise acceptance](enterprise-acceptance.md) and
[hardware acceptance](hardware-acceptance.md).

## Current candidate requalification

0.38.2 improves first-run onboarding and repository hygiene while retaining the 0.38.1 control-plane qualification evidence. See the [0.38.1 non-GPU qualification](non-gpu-release-qualification.md) for the current results and gates; the table above includes historical evidence and is not a claim that each item was rerun.

## Before public launch

- Obtain explicit maintainer approval and validate original source and all
  third-party notices/rights; separate distribution of runtime artifacts.
- Enable private vulnerability reporting, identify maintainers, document scope.
- Create public repository and tag only after approval; execute the included
  CI matrix again on that repository and record reproducible results.
- Do not advertise production or hard GPU partitioning; publish the hardware,
  workload and FTO limitations prominently.

GitHub repository settings to configure after explicit publication approval:
enable dependency alerts, secret scanning and push protection, suitable
code scanning, private security reporting, and protect the default branch
with review and required verification checks. The included Dependabot
configuration requests review of GitHub Actions updates only; the exact
hash-locked Python and OS runtime inventories require a coordinated manual
refresh and actual image requalification. See
[GitHub repository best practices](https://docs.github.com/en/repositories/creating-and-managing-repositories/best-practices-for-repositories)
and [private reporting](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately).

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

## 0.38 local qualification delta

Heterogeneous same-card model contracts and local independent model fixtures, immutable profile config, reallocation planner and operator GPU qualification client are implemented. Local host has no qualified GPU observation. No actual GPU image/physical multi-card/real vLLM/UDS, live ownership reallocation or physical GPU fault proof. See [heterogeneous slices](heterogeneous-model-slices.md).

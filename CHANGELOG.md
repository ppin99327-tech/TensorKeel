# 1.0.0-rc2 — source-only technical preview

- Persistently fence previous Worker sessions during quarantine and legacy recovery; replicas reject the old identifier after release.
- Reject malformed and ambiguous KV metrics and recheck fresh admission immediately before dispatch; stale reservations cannot send inference requests in strict routing mode.
- Add privileged resource accounting by tenant, profile/model and worker/replica, with bounded coverage and explicit separation of configured-rate estimates, unknown attempts, and current reported GPU telemetry. No physical GPU cost or real savings is claimed. The four-language admin/operator console exposes the same bounded read-only data, with role-denied and stale-session guards.

R13 release follow-up: correct source-packaging CI version drift and cross-document regression; update the distributed filelock pin to 4.6.1. One upstream Pillow advisory remains; the strict dependency gate does not qualify the affected OCI image.

The frozen R13 implementation completed bounded local PG/Kubernetes/browser regression, stopped CPU rollback and current one/two-card NVIDIA reference acceptance. The subsequent documentation wrapper and locale-test correction preserve product runtime; see [RC2 release notes](docs/rc2-release-notes.md) for exact evidence boundaries. The corrected source does not have a full successful intended-commit hosted CI record; current managed engine OCI qualification and formal FTO remain separate and unresolved. No runtime image, model weights, production support or patent clearance is offered. See the maintainer checklist for independent source-rights and publication requirements.

# 1.0.0-rc1 — private release candidate (qualification pending)

- Audited, bounded operator support export; fixed-code triage and configuration/rollback checks without automatic destructive actions.
- Keyed PostgreSQL logical-backup row integrity and restore/promotion seals; credential rotation fails closed on changing snapshots.
- English first-run UI with persisted explicit locale and guided CPU, GPU enrollment and model workflows; four language support remains.
- Bounded hardware-observer input and source/freshness provenance; fair paired CPU workload comparison reports adverse cases instead of suppressing them.
- Time-driven fault-soak benchmark with bounded independent safety limits and raw partial failure evidence; fixed 64-round cap removed. The R10 64-round hosted runs each completed 8192 CPU jobs but did not meet 600 seconds, and are not production hardware evidence.
- Signed source-publication rights review and commercial admission market-specific FTO review gate. No legal clearance or public publication implied.

The previous R10 batched regression executed 551 instances (547 unique) with no skips or failures. This candidate is separately qualified; historical evidence and all physical GPU, full OCI, public source rights gates remain distinct.

# 0.44.0 — TensorKeel brand and enterprise console

- Rename the public project to TensorKeel; maintain existing API paths, Kubernetes chart/resource names, environment variables and persistence schema compatibility. Existing signed release reviews are version-bound and require a new review.
- Refresh original four-language enterprise console visual design, retain actual operational data and controls.
- Carry non-GPU qualification improvements and separate actual-image scan gates forward. No public publication or GPU performance claim.

### Additional release-candidate hardening (unpublished)

- Correct test-only fixture admission pacing and explicit disposable migration DSNs following full-candidate integration failures; the strict production comparator and DB guard are unchanged. See regression evidence.

- Validate the exact hosted CI commit, attempt, job coverage and source archive digest; retain raw strict OCI scan evidence and explicitly distinguish authenticated provenance from local checks.
- Guard expired/revoked credentials at request boundaries, prevent local credentials from being forwarded to external introspection, add security audit and alert regression tests.
- Require a fresh model health witness before managed replica activation; exercise blue/green version canary, rollback, tenant receipts and warm locality in local HTTPS fixtures.
- Add reviewed PostgreSQL 17→18 schema-v1 data-only migration with permanent target fencing on abort, source cutover fencing and strict catalog checks; actual loopback 17.12→18.7 rehearsal passed 10 Hub checks and separate 3/3 serving-ledger migration checks, with 4/4 real-PG gate regression. Serving migration is restricted to the reviewed same-schema and policy; unknown changes remain blocked.
- Add a 128-slot combined logical fault workload. Actual CPU HTTP run completed 768 distinct jobs in 152.207 seconds, rejected 98 stale completions and safely re-dispatched 98 deterministic jobs; not physical hardware qualification.
- Add opt-in conservative workload/KV pressure, fault-domain and SLA-target ranking with paired synthetic comparisons, preserving unfavorable results and existing default behavior.
- Block known unqualified managed SGLang 1.0.1 and vLLM 0.36.0 runtime contracts pending upstream dependency/security qualification. Identify exact vLLM apt-owned duplicates and preserve uncensored pip-check conflicts in a non-executable diagnostic image lane. Keep protocol and independently reviewed external endpoint support distinct from runtime qualification.

See [supply-chain gate](docs/supply-chain-release-gate.md), [PG major upgrade](docs/pg-major-upgrade.md), [joint fault soak](docs/fault-soak.md), [model flow](docs/model-enterprise-flow-validation.md), [workload routing](docs/workload-routing.md), and [SGLang blocker](docs/sglang-security-blocker.md). Separate real GPU, actual OCI and commercial clearance gates remain.

# 0.43.0 — release qualification and enterprise operations

- Bound PostgreSQL socket recovery and readiness; three independent CNPG recovery rehearsals with durable evidence.
- Exact CUDA wheel metadata validation, pinned engine OCI review/scan matrix and signed auxiliary release gates.
- Reproducible CPU serving benchmarks, operator-measured capacity scenarios, redacted diagnostics, reviewed model rollout plan and four-language planning console.
- Expand quickstart, deployment and maintainer guide. Physical GPU scale, engine runtime, formal legal clearance and production certification remain separate gates.

# 0.41.0 — P0 guarded deployment operations

- Durable managed replica admission and fenced apply intent, controller scale/launch workflow, readiness and drain safety.
- Reviewed fixed ClusterIP and immutable dedicated vLLM/SGLang/llama.cpp image contracts; offline context and local HTTPS fixtures.
- Signed node inventory, replay/UUID fencing, and 13-view console with read-only coordinator status. No blind scheduling or actual hardware attestation.

# 0.40.0 — enterprise serving plane preview

- Reviewed dedicated whole-GPU model endpoints, protocol adapters, bounded inline PNG vision, tenant quotas, PostgreSQL receipt accounting and revocable API keys.
- Dedicated NVIDIA deployment templates, scale/update/rollback/availability plans and opt-in guarded operator CLI apply. Advisory autoscale only.
- Content-addressed model repository and cache with verified incremental/resumable publication.
- Four-language service and API Key console with fixture HTTP and browser integration; no actual reviewed GPU image/engine/cluster deployment.

# 0.39.0 — network discovery and model installation preview

- Add Linux InfiniBand/RoCE v2 discovery and reviewed 1–128 whole-GPU topology plans, including NUMA, rate and trust-domain checks; no native distributed data plane.
- Add opt-in admin model staging, safe immutable Safetensors installation and verification shared by CLI and GUI, review metadata and deployment configuration generation. No automatic deployment or model execution.
- Add two four-language console views with actual browser integration exercises and admin/tenant permission checks. Prior hosted CI and image reports apply to 0.38.3 only.

# 0.38.3 — non-GPU integration qualification

- Add actual loopback HTTPS Keycloak introspection/revocation and authorization lab and required true AF_UNIX fixture transport gate, without a TCP downgrade.
- Treat transient empty/null EndpointSlice endpoints during real CNPG promotion as not ready; continue bounded polling until exact writable target appears.
- Strengthen actual Kind/Calico cross-node policy and CNPG primary loss/rejoin/Hub recovery gates on disposable clusters.
- Require full CPU PG-only image SBOM and scanner evidence with strict policy, recoverable private logs, and no unreviewed findings exclusions.
- Preserve the source-only release scope. Actual GPU execution, vendor CUDA/vLLM artifacts and production physical sites remain independent gates.

# 0.38.2 — first source technology preview preparation

- Add a real, temporary loopback CPU API playground and self-contained tenant client example; stop on Ctrl+C/termination and clean up workers and ledger.
- Fix demo startup outside the repository root and ephemeral port reporting; emit the URL only after the listener is bound.
- Verify staged Git source inventory against the exact reviewed manifest and refuse unreviewed files, unresolved conflicts and unstaged changes.
- Simplify the project entry point, add first-run guidance and explicit source-only pre-release checklist. No public release executed.

# 0.38.1 — non-GPU release qualification and hardening

- Harden digest validation, slice estimator charges, and single-lease matrix execution.
- Reject model PVC mounts that overlap application/runtime or other model mount roots.
- Make software-slice/model/tenant labels searchable; test all four locales in a real browser.
- Synchronize chart, API and source release versions; add document and pinned CI checks.
- Replace the vulnerable candidate-only CUDA setuptools pin, preserving historical A100 evidence.
- Close SQLite test fixture connections explicitly while preserving transaction behavior.
- Extend CI with clean source installation/rollback, representative capacity and sustained CPU workload checks.
- Add real PostgreSQL heterogeneous scheduling, concurrent claim, persistence and result storage regression tests.
- See [non-GPU release qualification](docs/non-gpu-release-qualification.md) for measured scope and remaining gates.

# 0.38 — experimental heterogeneous model slices and qualification

- Distinct reviewed per-slice model contracts, Hub bounded per-owner scheduling, per-profile receipt/notifications, independent model executor and read-only model-profile mounts.
- Safe standalone reallocation review, without live ownership/budget mutation or unsupported claims.
- Operator-qualified hardware and isolated live model-slice job acceptance tool; actual local GPU unavailable.
- Real separate loopback fixture engines for combined heterogeneous path; no true GPU/model/UDS evidence.

# 0.37 — experimental independent model-instance slices

- Per-instance model/KV/workspace/static reserve contract with exact model manifest and tokenizer binding.
- Private Unix HTTP engine lifecycle, status, lazy warmup, independent failure/recreation/idle reclamation and fail-closed unconfirmed process cleanup.
- Bounded non-streaming generation, existing tenant quotas and slice isolation; no hard device isolation.
- Actual private loopback mock subprocess acceptance (Unix sockets blocked by local sandbox); vLLM, CUDA, actual Unix transport, live K8s/PG and licensing not validated.

# 0.36 — experimental software-isolated matrix slices

- Single physical parent Worker, explicit per-tenant owned slices, capacity and work-unit reservations, independent trusted child processes.
- Layout binding at enrollment and each lease, independent runtime checks, no arbitrary code path; CPU process failure and recovery, static K8s layout mount and four-language UI.
- Optional cooperative PyTorch CUDA allocator context path, real GPU execution not yet tested. No hardware partition, MIG/MPS, HAMi, transparent CUDA hooks, or commercial qualification.

# 0.35.1 — optional tail-drain experiment

- Compare recent successful lease intervals on compatible ready peers and bound quiet-queue drain deferral to the slow Worker's own latest completion.
- Stable eight-scenario, three-size matrix plus abrupt slowdown stress cases; tradeoffs documented. Default policy unchanged, commercial mode refuses experimental switch.
- No new GPU/model runtime results or claim of universal speedup.

# 0.35 — delivery and acceptance candidate

- Deterministic text-only source ZIP with explicit path inventory and hardened bounded archive validation.
- Offline installation and stopped CPU version-switch/rollback rehearsal, no production database mutation.
- Seven-scale independent HTTP Hub/SQLite/POSIX acceptance with simulated correlated device/node/power/memory faults.
- Explicitly authorized live workload benchmark client and local fixture validation.
- Opt-in pressure policy refinement (see benchmark tradeoffs); no hard VRAM isolation or GPU throughput claim.

# 0.34 — enterprise engineering candidate

- Offline GPU Worker image context preparation with exact CUDA wheels or reviewed immutable vLLM base, strict runtime entrypoint and local SBOM/scan gate.
- Opt-in model/cache-aware routing, normalized tenant unit limits, mixed-length batching and bounded deferral.
- Scoped OAuth2 token introspection, pseudonymous audit and alerts.
- Multi-fault-domain reserve/maintenance planner. No live enforcement.
- Local synthetic scheduler comparison; physical GPU, GPU image scans, external IdP and current live PG/Kubernetes validation remain open.

# 0.33 — strict Kubernetes deployment

- Opt-in network ingress/egress boundaries, explicit backend endpoint allowlists, TLS in non-commercial deployment and independent projected Hub authentication Secret.
- Separate CPU developer mode; production CNI, certificate and tenant identity acceptance as documented.

# 0.32 — authenticated enterprise monitoring

- Shared ledger health, queue age, capacity and recent terminal job metrics; replica-aware rules; least-privilege TLS scrape and reproducible Prometheus validation.
- Additive status/ended index; use a planned database migration window for large existing ledgers.

# Changelog
## 0.42.2 — Explicit release image scope and CUDA build recheck

- Restrict CPU release candidates to the PostgreSQL-only Alpine HA/S3 image family, subject to exact current-image scan. Earlier 0.42.1 actual Debian development pool scan found 2 Critical and 65 High blocking matches; do not distribute that image. The development diagnostic still preserves full findings.
- Recheck CUDA OCI build on an explicitly disposable hosted CPU runner with further unused SDK cleanup; existing 35 GiB gate unchanged. No GPU execution or runtime clearance.

## 0.42.1 — Release qualification and commercial review fences

- Reject signed review manifests from earlier product versions. Retain authorization gates and explicit preview-only restrictions; no legal or production approval implied.
- Preserve source license notices in distributed images and strengthen build and audit evidence.

## 0.42.0 — Enterprise P1 operations and P2 qualification

- Actual disposable Kubernetes API validation for P0 serving manifests, fixed reviewed ClusterIP and negative MIG-mode gate; no live Pod or GPU proof.
- Whole-GPU group reservation and native NCCL acceptance workload, reviewed topology and isolated Job manifests; physical RDMA execution pending.
- Durable tenant-scoped request locality, bounded reviewed warm-up and cold invalidation (no KV tensor sharing or live migration).
- Durable logical fault-domain gating, request drain and reviewed recovery; physical fault validation pending.
- Signed, expiring controlled-trial node eligibility, immutable operator policy and explicit revocation; never automatic production admission.
- Read-only four-language operational triage and conservative job-queue trend, staged 1/2/8/128-card acceptance harness, public locked dependency metadata checks.

## 0.15.0 — private engineering preview
- Executable clean-room CPU reference quickstart through Hub and real worker processes.
- Explicit inventory Helm chart and generated scoped values; no default secrets.
- Offline SQLite handoff guards and pre-promotion abort; schema marker and pre-reap startup guard.
- Commercial end-to-end HTTPS, separate CA-only worker mount and health probes.
- English README, architecture, operating guides and CI candidate.
- Public licensing and physical validation remain blocked.

## 0.16.0 — private engineering preview
- Versioned OpenAPI envelope source and HTTP contract tests.
- Shared role/route check, strict JSON and HTTP envelope, bounded accepted sockets, safe worker origin and no proxy forwarding.
- Fail-closed local atomic credential file rotation, multi-Hub real HTTP tests.
- Clear dashboard state on token change/error; translated accessibility labels and live status.
- Browser CI checks defined; Chromium executable unavailable in current environment.

## 0.17.0 — private engineering preview
- Atomic guarded startup DDL, no schema changes before fencing/policy checks.
- Optional bounded PG connection reuse, explicit read-write transactions, ambiguous commit and connection counters.
- Operator read-only independent inventory matching and opt-in reference job coverage harness; worker completion counters scoped to ops.
- Four-round 128-slot synthetic/CPU HTTP workload regression with Hub process outage and duplicate receipts.
- Actual PG, physical GPU, Kubernetes and legal gates remain open.

## 0.18.0 — private engineering preview
- Fenced restore staging and exclusive publication; actual subprocess crash regression before and after publication.
- Preserve device quarantine, invalidate stale telemetry, refuse stale sidecars and fenced backup sources.
- Strict archive manifest and job/object verification; durable local commit marker, read-only offline POSIX lifecycle audit.
- No automatic object deletion, authenticated archive, or independently verified site fencing.

## 0.19.0 — private engineering preview
- Absolute input deadlines including TLS handshake, aggregate HTTP header cap.
- Authenticated wire-byte reservation with separated worker/client large-body lanes and one large body per principal; bounded depth-first JSON validation.
- Per-tenant streaming cap and bounded stream event writes, operational overload counters.
- Actual local socket deadline/budget/recovery regression; no distributed DoS or platform resource certification.

## 0.20.0 — private engineering preview
- Signal-driven Hub readiness drain, admission recheck, bounded active-handler and janitor wait before database closure; nonzero deadline exit.
- Worker graceful in-flight completion/heartbeat, authenticated idempotent departure with durable stale-session tombstone; preserve quarantine.
- vLLM supervisor keeps engine alive while Worker drains; generated Hub/Worker pod grace periods and ordered upgrade instructions.
- Actual Gateway/Worker subprocess SIGTERM, deadline exit and shared-ledger regressions; no actual K8s or GPU rollout certification.

## 0.21.0 — private engineering preview
- Fix real PostgreSQL ambiguous-column error in fair virtual-time upsert.
- Real PostgreSQL 17.12 extension test: shared result store, departure and
  restart, monitoring, duplicate receipts and durable session fence.
- Real PG 128 synthetic slot HTTP repeated regression, no production GPU.
- Isolated actual synchronous primary/standby process failure and controlled
  promotion regression, including three stale Hub connections, preserved
  completed receipts and in-flight lease. No CNPG or hardware HA claim.

## 0.22.0 — private engineering preview
- Actual Helm lifecycle and strict server dry-run on Kubernetes API v1.34.0
  and v1.36.8 with real etcd, including CNPG CRD and 128 Worker manifests.
- Real Chromium 4-language desktop/mobile dashboard checks; displayed version
  derives from OpenAPI, preserve CSP, screenshot evidence.
- Clean ZIP verification tool, static Docker COPY import closure, upgrade
  CI real-PG extended coverage and correct Helm lint namespace.
- Actual Kubernetes workload/runtime, physical GPUs, S3 and licensing remain open.

## 0.23.0 — private engineering preview
- Strict S3 HTTPS origin, explicit CA trust, fresh SDK Session per store,
  custom path style and no ambient proxy; CA-only Hub Secret mount.
- Actual TLS S3-compatible service, conditional write concurrency/checksum/
  credential tests, object outage retry, verified backup and guarded
  second-bucket restore, corrupt result rejection.
- Actual PostgreSQL + S3 reference scale test, 128 synthetic GPUs.
- Rootless OCI runtime preflight identified missing cgroup mount; no workload
  or container image build claim.

## 0.24.0 — private Kubernetes deployment hardening
- First actual standard GitHub Actions Ubuntu OCI build and Kind Kubernetes Pod smoke.
- Worker startup retries only temporary transport/502/503/504 failures with same session, bounded backoff, responsive SIGTERM; HTTP and certificate failures stay fail-closed.
- Cold-start CI deliberately holds Hub deployment at zero while both workers start, then resumes Hub and requires both registered and zero Pod restarts.
- No physical GPUs or production distributed HA measured.
- Guard PostgreSQL UTF8 server/client encoding before ledger operations; explicit configuration error for SQL_ASCII.

## 0.25.0 — real three-node CloudNativePG HA acceptance
- Actual private standard GitHub Actions runner: three Kind Kubernetes 1.34.3 nodes, CloudNativePG 1.28.4 with three synchronous PostgreSQL 18.4 instances, three Hub Pods and two CPU Workers.
- First full-stack deployment uncovered a PostgreSQL SUM(BIGINT) Decimal serialization defect in the real HTTP usage/summary endpoints; explicitly preserve mathematically integral counters as JSON integers. A real PostgreSQL regression proves exact precision for a counter >2^53.
- Stop the isolated worker-node container hosting primary PostgreSQL; CNPG automatically elects another primary without force-promotion. Previously committed result and idempotency key persist; new reference job succeeds after 68.22s observed fixture sequence.
- Restart the old node; all three database instances recover; replace a Hub Pod and verify both results from a replacement. Logical nodes on one hosted VM; observed result is not production RTO/RPO or physical-GPU certification.

## 0.26.0 — private supply-chain engineering
- Default Linux/amd64 CPython 3.12 application dependency locks, with hash enforcement and binary wheels; alternative platform build must use an explicitly development-only mode.
- Separate optional S3 full closure; actual wheel metadata and hashes recorded.
- Private image audit harness, dated full-image component, declared-license and known-vulnerability evidence; no commercial clearance inferred.

## 0.27.0 — patched Alpine candidate and first-card acceptance preparation
- The expressly selected Alpine v3.25 amd64 CPython 3.12 route installs exact, repository-signature-validated BusyBox, Kerberos and SQLite fixes plus the OpenSSL CLI; pinned wheels retained. Debian default unchanged.
- Isolated image scan and actual PG17/PG18/signature acceptance harness, no registry publication. Review gates still require actual results and legal approval.
- Operator-ready one-card CUDA probe and two-tenant application quota/idempotency/isolation pilot (offline logic tests only; physical GPU and interruption qualification outstanding).

## 0.28.0 — private engineering preview
- Runtime and operator SQLite connections reject unexpected catalog definitions and unsafe virtual-table, trigger, view, attachment and extension operations before integrity checks.
- Existing expected-schema ledgers and guarded migration remain supported. Rehashed tampered archives rejected; absent tables fail closed.
- Standalone Colab GPU numerical smoke: actual T4 / CUDA 13.0, 16/16 exact integer-valued FP32 batch products; not a project deployment or physical GPU cluster test.
- Residual SQLite FTS5 vulnerabilities and full Kubernetes rolling upgrade / rollback still open.

## 0.29.0 — authenticated PostgreSQL logical recovery
- New operator-only schema-v1, same-major PostgreSQL backup using real pg_dump data-only plus exported MVCC snapshot, authenticated HMAC manifest, exact table coverage, result-object checksums and storage mapping binding.
- Explicit fresh isolated target database; static reviewed DDL, durable pre-load guard, real pg_restore single transaction, pending guard until matching restore-instance and operator fencing evidence. Unknown queued/running jobs become lost, never silently replayed. Old observed worker sessions revoked; SQLite restore and offline handoff now revoke them too.
- Real two-PostgreSQL-cluster (same VM) + TLS S3Proxy two-bucket acceptance: 33 checks including concurrent post-snapshot commit exclusion, modified archive, truncated data rollback, failed/guarded startup, actual source DB connection fencing, result restoration, new task and CLI re-backup.
- Source cannot be directly restored over or auto-promoted. Does not provide PITR, encryption, automatic physical site fencing, cross-major DB migration, or physical GPU validation. See docs/pg-logical-recovery.md.

## 0.30.0 — guarded sequential Worker deployment
- Durable cluster-wide guarded rollout begin/complete through the existing operations ledger; exact idempotent receipt, session fingerprint, point-in-time matching idle capacity, no new leases while drained, ordinary resume blocked.
- Proven new session on the same physical slot, clean old departure receipt and revocation (or explicit unknown-departure reconcile), independent old-process stop attestation, health checks before accepting work. Suppress even configured pure-matmul replay for unknown active work in a guarded rollout.
- Single-worker immutable digest-only Helm stage planner with exact rollback values, operator client and runbook. Commercial review and mixed-version Hub guard restrictions remain.
- Actual private 3-Hub / 2-Worker Helm CPU test: one active batch and 69 continuous jobs, three verified stage outcomes, 70/70 task results and idempotency, no observed retries. Exact candidate image inputs recorded.
- Full-source CI candidate: fix invalid YAML scalar, pin tested PG17.12 digest, use bounded Ubuntu24.04 jobs/full real-PG test suite; configuration parsed, private targeted workflow independently succeeded.

## 0.31.0 — private development candidate
- Original source license selected by owner: Apache-2.0; no publication yet. Third-party notices separated from the original source license.
- Optional explicit PostgreSQL-only runtime; fail closed without DSN and never create local SQLite ledger.
- Separate clean-final-stage Alpine CPU image intended to exclude SQLite entirely. Actual image tests and scan required; not a claim of a patched SQLite library or GPU-image coverage.

# 1.0.0-rc1 qualification record (private candidate)

This is a source candidate, not a public release, production certificate, or legal
clearance. It inherits the individually verified 0.44.0 R10 source baseline.
The R10 archive SHA-256 is `1ae386a4c1280e63f7d198ac115478e1956387a8398eb8b341579ebbc96e3e43`.
Its 551 local execution instances (547 distinct test IDs) passed, without skips;
that evidence does not certify modified source or auxiliary runtime OCI images.

## Changes under qualification

- Operator support: audited aggregate-only support export; fixed-code triage;
  configuration fingerprint and rollback preview, never uncontrolled live mutation.
- Data protection: keyed row-level PG backup integrity and post-restore seal;
  same-count tenant/data mutations and missing seals keep the target fenced;
  changing credential snapshots revoke cached identities.
- Onboarding: English default, persisted explicit language, four localized stages;
  first CPU receipt is measured, GPU/model prerequisites rather than auto-install.
- Observation: bounded observer snapshots, declared source and time; fixture data
  cannot be submitted as live by the CLI. This is not sensor attestation by the
  server; independently authenticated real hardware data is still needed.
- Workload comparison: report all offered requests, modeled busy ratio and fault
  recovery proxy and retain unfavorable cases. Model slowdown can worsen SLO;
  actual GPU utilization and model execution cost remain unverified on this source.
- Benchmark fixture: monotonic time-driven minimum duration, independent deadline
  and maximum-round safeguards, partial evidence on failure. R10 hosted CPU
  experiments completed 64 rounds/8192 jobs each, but both exited nonzero because
  the old cap stopped before 600 seconds. They are not accepted 600-second runs.
- Commercial boundary: source-only publication review and v2 signed runtime
  market-FTO review gate require explicit reviewer evidence; no legal clearance,
  third-party distribution rights, or commercial approval implied.

## Gates remaining

Validate this exact candidate in a clean extraction including real PostgreSQL and
Kubernetes API checks, UI localization, long CPU/HTTP/PG soak, and exact support
scope. Run real CUDA Worker, latest GPU end-to-end, multi-card and multi-node
hardware/topology/RDMA and physical fault-domain tests separately. The current
mandatory managed vLLM and SGLang versions are blocked by upstream dependency
and security constraints; external endpoints or audited optional runtime support
must remain explicit. No MIG/MPS, no CUDA API interception, no hard GPU memory
partition claim, no automatic public submission.

Do not interpret counts or synthetic scenarios as comparative GPU/model performance.

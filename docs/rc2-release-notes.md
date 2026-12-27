# TensorKeel 1.0.0-rc2 — source-only technical preview

**Source-only technical preview / pre-release.** Original source Apache-2.0.

This preview offers the local CPU reference evaluation and source for review; no qualified OCI release, production installation, model weights or commercial/patent clearance. The corrected candidate has no complete successful hosted CI record. Upstream dependencies, unqualified deployment/image scope, third-party rights and independent FTO remain unresolved. See the maintainer checklist for separate publication requirements.

Suggested GitHub description:

> Application-layer NVIDIA GPU resource pooling for trusted Kubernetes workloads: tenant governance, durable receipts, fault-aware scheduling, and operations console.

## Scope

This candidate combines tenant-aware allocation and logical application
slices, PostgreSQL-backed receipts and disaster-recovery controls, model
lifecycle planning, RBAC and auditing, KV pressure observations, resource
accounting, and a multilingual console. It keeps the established 1.0.0-rc2
runtime, packaging version and technical identifiers. Release documentation, a locale-test expectation and independent CI matrix scheduling
changes do not create a new runtime version.

## Public-safe acceptance record

The frozen implementation tested was R13, source ZIP SHA-256
`3aab6dfca133fdb974bea75a519300ce36633e3ebadb1a346b74ada4b296a607`;
453 manifest files. The release wrapper and follow-up test/CI/documentation corrections
change no product runtime or dependency locks. The later hosted run below
was executed on the documentation-only wrapper, not on the final corrected checkout.

| Test scope | Observed result |
|---|---|
| R13 exact local batched suite | 595/595 executions, 591 unique IDs, no errors/failures/skips; additional 21 overlapping PG18 checks passed |
| Actual non-GPU integrations | PG17.12→18.7 migration and integrity gates; actual Kubernetes API 1.34.3 and etcd 3.6.8; CPU install/stopped rollback; 6 actual browser suites, zero page errors |
| Physical GPU inventory | Two NVIDIA RTX A6000 devices in a controlled single-host reference lab |
| Software slices on one card | 8/8, separate processes and 512/768 MiB application allocator caps. One process's 400 MiB + 192 MiB allocation request was rejected by the allocator while the other held 640 MiB and could compute. Correct outputs; resources released after process exit. |
| Single physical Worker | 11/11, actual CUDA reference computations, TLS + PostgreSQL, tenant/receipt checks and Worker/Hub restart |
| Two physical Workers | 16/16 correct small reference jobs, eight per GPU. Synthetic node fault and actual Worker stop/restart; stale session rejected, one post-recovery job persisted |
| Two physical devices, standalone NCCL fixture | 4,096-element AllReduce and AllGather both exact; not a multi-host RDMA test |
| Earlier R12 logical CPU/PG soak | 128 logical Workers, 10,496 CPU reference tasks, 601.697 seconds, six combined logical faults; 294 old receipts rejected, durable accounting consistent. R13's 40-file measured source closure was byte-identical. Not an all-R13 hosted CI result or 128 GPU test. |

The GPU fixture evaluates trusted application processes. Allocator caps do
not constrain every driver/library allocation; there is no hard VRAM or SM
partition, hostile process sandbox, transparent CUDA hook or general vGPU.
GPU reference tasks are small correctness cases and do not establish real
LLM throughput/latency/SLO, arbitrary distributed execution or hardware
fault tolerance. Initial fixture setup failures were corrected and tests
rerun; only successful reruns count.

### Hosted verification and follow-up (2026-12-27)

The documentation-only hosted candidate completed 18 job lanes: 13 successful,
4 failed, 1 cancelled. The successful lanes include real PostgreSQL, Kubernetes,
three CNPG recovery repetitions, network policy, identity/Unix transport, CPU
rehearsal, PG-only images, development image diagnostics, and the CUDA Worker,
llama.cpp and distributed-image CPU builds/scans. A diagnostic job succeeding
does not qualify its image for release.

- Actual hosted PG-only HA and S3 images, CUDA Worker, hardened llama.cpp and
  distributed reference images each reported zero blocking vulnerability matches
  at the scan date. The development pool reported 67 blocking matches and is
  excluded. The CUDA Worker was import-checked on a CPU runner; it did not
  execute CUDA. The hardened llama.cpp engine did not start a model. No OCI
  images are included in the source release; immutable registry manifests and
  distribution rights remain separate.
- Hosted browser job failed on a stale locale-test expectation. The minimal
  correction independently passed seven real Chromium/Node suites (four
  languages, zero page errors); no application runtime change. The original
  hosted failure is retained.
- Python 3.10 hosted lane was cancelled when its sibling failed. An independent
  local reproduction using Python 3.10.22 and Node 22.24.0 verified the source
  inventory and byte reproducibility, then ran smoke/compileall and CPU
  quickstart: 595 unittest cases, 573 passing and 22 explicit real
  PostgreSQL/Kubernetes-environment skips, no failures or errors. Node UI
  tests passed. Matrix fail-fast is now disabled so future lanes run
  independently. This does not convert the old hosted cancellation into success.
- The Python 3.12 strict dependency check found the active Pillow advisory
  GHSA-rr9w-vmjp-9cg9; the vLLM and SGLang native OCI jobs stopped before
  any pull because the measured runner disk was insufficient. Upstream
  dependency constraints remain unresolved. No failed job was waived.

These observations are scoped to their exact inputs/fixtures, not a claim
that the corrected candidate passed the full hosted workflow.

### Evidence identity

The original evidence is retained privately. These SHA-256 identifiers bind
the observed results to their original records, not a public download URL,
signature, independent attestation or formal legal clearance:

| Artifact | SHA-256 |
|---|---|
| R13 exact source ZIP | `3aab6dfca133fdb974bea75a519300ce36633e3ebadb1a346b74ada4b296a607` |
| R13 local regression plus browser evidence archive | `fadf24cb3f1c22f98bbbcfa092f29a70103e1766119450cfc49bc11564c16b15` |
| R13 original GPU acceptance report | `f87848e2d82d07955d5603fb02c667f7f72a6ad121c26128471f462b9ee88106` |
| R13 CUDA reference evidence archive | `148be38f25b8748b75b59552918b0fdc22ef16f19c6de9a1d081b507c793ed66` |
| R13 dual-Worker raw acceptance record | `3e74e4405b3742a98d39818893dcafabb1a53ecba38e4c75e6a3cd3c733ee2c0` |

Raw private records, credentials, host identifiers, device UUIDs, account
details and model artifacts are not included in the source distribution.

## Support and exclusions

- Reference CPU API and dedicated trusted NVIDIA application Worker paths:
  demonstrated as above. Deployment and production qualification remain separate.
- 1–128 logical Worker counts are supported by configuration/rehearsal.
  Only one and two physical cards have current bounded reference evidence.
- Logical fault simulation, lease fencing, migration and stopped rollback are
  not physical rack/power/network or site failure verification.
- Optional vLLM, SGLang, llama.cpp and distributed images are **gated**;
  source recipes and prior component/OCI evidence do not establish eligibility
  of any newly built image. The source release includes no OCI images.
- The strict dependency advisory gate still fails for an upstream active
  Pillow advisory; do not distribute an affected image or weaken the gate.
- Multi-host RDMA, actual 8–128 GPU workloads, physical fault injection and
  production Kubernetes GPU Pods, full intended-commit OCI qualification and registry provenance, signed
  provenance, independently verified distribution/FTO remain open.

## Reproduce and prepare GitHub release

Use [Source release procedure](source-release.md) and the [maintainer
checklist](first-public-release.md). Record the exact final source archive
SHA-256 as a separate attachment, verify archive coverage and reproducibility,
and verify provenance and security controls on the actual approved repository.

Recommended tag: `v1.0.0-rc2`, marked pre-release / technical preview.
Attach source-only ZIP and SHA-256, not raw private evidence or an OCI image.
A documentation-only wrapper is not an all-green hosted CI run of that new ZIP.
The full source/enterprise release still requires the actual intended-commit
hosted CI gate, approved signed [source ownership and rights review](source-rights-review.md),
independent market-specific FTO review, branch controls, private vulnerability
reporting and trusted signatures. This source-only evaluation preview does
not claim those gates passed and is separately scoped in the maintainer
checklist. The executable default evaluation does not install the blocked
Pillow/engine dependencies; source recipes for unqualified OCI lanes are
reference-only and must not be built or started. Repository Actions remain
disabled for this preview. No commercial, patent or production clearance is
claimed.

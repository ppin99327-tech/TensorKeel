# TensorKeel

![TensorKeel mark](docs/assets/tensorkeel-mark.svg)

**Application-layer NVIDIA GPU resource pooling for trusted workloads on Kubernetes.**

[简体中文](docs/README.zh-CN.md) · [Quickstart](docs/first-run.md) · [Release notes](docs/rc2-release-notes.md) · [Support matrix](docs/readiness.md)

**1.0.0-rc2 · Source-only Technical Preview · Apache-2.0 original source · real two-GPU reference acceptance passed, not production-certified**

> **Preview scope:** Evaluate the local CPU quickstart and synthetic console only.
> No OCI images, drivers, model weights or production deployment are distributed
> or qualified. The source includes experimental reference recipes and text
> dependency locks, including unresolved upstream advisories. Do not build,
> pull or start the vLLM, SGLang, distributed, development or other unqualified
> OCI workloads from this preview. The enterprise CI workflow remains a strict
> private qualification procedure; Actions are disabled in this publication
> repository to avoid executing these optional lanes or exposing raw artifacts.
> The full hosted verification did not pass and market-specific FTO is not cleared.

TensorKeel makes a pool of dedicated physical GPU Workers available to trusted
application clients through an authenticated job API. It handles allocation,
tenant governance, receipts, operations, and optional logical software slices.
Formerly GPU Fabric; compatible API paths, resource names, environment variables
and storage identifiers remain unchanged.

## Why TensorKeel?

- Authenticated job API with weighted queues, quotas, leases and durable receipts.
- Logical application slices and separate trusted execution processes, without a
  virtual CUDA device, MIG/MPS, CUDA interception or transparent VRAM exchange.
- PostgreSQL-backed control plane, Kubernetes/Helm manifests, bounded failure
  handling, scoped credentials, TLS, monitoring and disaster recovery workflows.
- Four-language operations dashboard (English, Japanese, Spanish, Simplified
  Chinese), cost estimates, SLO observations, diagnostic export and model plans.
- Explicit measured-versus-estimated evidence. Unknown costs, stale telemetry,
  incomplete coverage and uncertain receipts are not presented as success.

This is for **trusted supported application workloads**, not arbitrary hostile
CUDA containers, hard VRAM/SM isolation, or general GPU virtualization.

## Try it in one command

Python 3.10+ on Linux or macOS; no GPU, Docker, cloud account, model download
or pip installation required:

```sh
python3 quickstart.py
```

Expected: two CPU Workers, idempotency verified, result `[[19,22],[43,50]]`.
This is a disposable real CPU reference lab, not production deployment.

```sh
python3 quickstart.py --serve
# or: synthetic 128-slot dashboard (no actual GPU telemetry)
python3 demo_console.py --port 0
```

Open the printed loopback URL using only the temporary demo token; stop with
Ctrl+C. Tokens must never be shared. See [first run](docs/first-run.md) for the local source evaluation. Deployment materials describe engineering
interfaces and prerequisites, not qualified deployment instructions for this
preview. Do not use this preview in production.

## Architecture

```mermaid
flowchart TD
    A[Trusted application / tenant] --> B[Authenticated API / Hub]
    U[Four-language operations console] --> B
    B <--> P[(PostgreSQL leases and receipts)]
    B <--> S[(Reviewed result storage)]
    B <--> W[Dedicated Worker / whole NVIDIA device]
    W --> C[Supported application and optional process slices]
    C --> G[NVIDIA GPU]
    O[Scoped observer / operator] --> B
    B --> M[Prometheus metrics and audit]
```

Use [API contracts](docs/api.md), [software slices](docs/software-slices.md),
[maintainer map](docs/maintainer-map.md), [enterprise serving](docs/enterprise-serving.md),
[resource accounting](docs/resource-accounting.md), [RDMA planning](docs/rdma-fabric-planning.md)
and [model installation](docs/model-install.md). Optional model runtimes, native
distributed execution and RDMA capabilities must be separately qualified before
deployment. The standalone NCCL reference test does not certify multi-host
RDMA, arbitrary distributed model serving, engine images or physical 128-card
operation.

## What has actually been tested?

| Acceptance | Evidence on frozen implementation |
|---|---|
| Local non-GPU regression | 595/595 execution instances (591 unique); 21 additional PG18 checks |
| Real browser / CPU install and rollback | 6 browser suites, including 24 role/language/viewport accounting checks; zero page errors; stopped binary-switch rehearsal passed |
| Real single-card software slices | 8/8; 512/768 MiB allocator caps; actual OOM in one process while the other continued |
| Real single-card Worker + TLS + PostgreSQL | 11/11; 5 real CUDA reference results and restart/receipt checks |
| Real two-card Workers | 16/16 correct jobs, eight completions on each RTX A6000; one additional job after a synthetic fault and actual Worker restart |
| Standalone two-card NCCL reference | AllReduce and AllGather exact results |
| Logical CPU/PG fault/load rehearsal | Earlier R12 run; 128 logical Workers, 10,496 reference tasks in 601.697s, six combined logical faults; exact 40-file tested closure unchanged in R13 |

The corrected source does not have a full successful intended-commit hosted
CI record. Unresolved upstream advisories and unqualified image/deployment
lanes are not waived. All evidence scope and digest details: [1.0.0-rc2 technical preview](docs/rc2-release-notes.md).
These are bounded reference results, not GPU throughput or production SLA
certification. The source-only archive includes no GPU runtime binaries or
weights. Actual GPU Pods, production physical fault domains, multi-host RDMA,
8/128 physical cards, model engine benchmarks, current immutable OCI scans,
distribution rights and FTO remain separate open gates.

## Learn, contribute and license

[Hardware acceptance](docs/hardware-acceptance.md) ·
[Release checklist](docs/first-public-release.md) · [Source reproduction](docs/source-release.md) ·
[Security](SECURITY.md) · [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md).

[Apache-2.0](LICENSE) covers the original project source; see [NOTICE](NOTICE)
and [third-party notices](THIRD_PARTY_NOTICES.md). Optional engines, drivers,
models and binary dependencies have independent terms. No OCI images, model weights, production services or deployment support
are offered. Third-party rights and market-specific freedom-to-operate (FTO)
review remain incomplete; no patent or commercial-use clearance is claimed.

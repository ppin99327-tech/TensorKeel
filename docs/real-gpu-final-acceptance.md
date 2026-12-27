# Final TensorKeel physical NVIDIA acceptance plan

This plan is prepared for the next stage, not executed on actual GPUs.
Only proceed after the exact source candidate and target runtime images
have passed their software, supply-chain and operational gates. Use an
authorized, isolated test cluster and test data; do not use customer
workloads, production credentials or unreviewed model weights. No paid
GPU allocation is authorized by this document.

## Scope and sequence

| Stage | Required evidence | Pass criteria |
|---|---|---|
| 0. Hardware inventory | Actual GPU UUIDs, model/driver/CUDA, PCIe/NVLink/RDMA topology, node identity, MIG/MPS status | Distinct expected GPU count; trained operator independently reviews identity; no MIG/MPS or unsupported CUDA interception |
| 1. Single actual GPU | Reviewed image, real worker/Hub/PG, CUDA reference math, repeat/duplicate receipts, metrics, restart | Exact result; device execution demonstrated, CPU fallback rejected; receipts match; no stale leases or duplicate compute |
| 2. Two/eight actual GPUs | Repeated authenticated jobs with simultaneous tenants, quotas, resource/fault fencing, real usage | Every physical GPU in inventory works; no wrong-device execution, no duplicate or lost acknowledged receipts |
| 3. Actual supported inference | One approved pinned small open model with engine-specific runtime; actual API streaming and nonstream, health, token accounting, load, restart | Actual model outputs and authoritative usage; no fabricated TTFT/TPOT; no unsafe replay. Model architecture, license, quantization and memory requirements reviewed |
| 4. Same-model replicas | Explicit reviewed replica endpoints and valid tenant keys, failure and health transition | Route only healthy eligible replicas; preserve quota and cross-Hub accounting; isolate faulty replica and reject overload |
| 5. Expanded physical cluster | 16/32/64/128 distinct physical GPUs, staged only as hardware available | Record each actual scale separately; concurrency, admission, telemetry, capacity and recovery verified. Never extrapolate 128 physical GPU support from CPU fixtures |
| 6. RDMA/distributed | Reviewed distinct hosts/NICs, dedicated isolated network, real backend and device-aware transport tests | Physical NIC/link observations, measured data transfer, actual distributed workload result and explicit transport identity; no claim of model parallelism without measured end-to-end model execution |
| 7. Production fault scenarios | Planned worker/server/network/storage fault injection in disposable hardware lab | Accepted tasks/receipts preserved or explicitly fenced; report measured RTO/RPO, no unauthorized replay. Real multi-host/rack/power failure requires real separate failure domains |

Use the existing approved operator probes in gpu_acceptance.py,
gpu_runtime_check.py, rdma_link_test.py, distributed_runtime.py and the
Kubernetes GPU gate docs. Record exact source SHA-256, image digest,
driver/runtime versions, cluster configuration, actual hardware inventory,
test duration, results and failure diagnostics. Do not enable fault injection
against production. Existing historical T4/A100 tests are not measurements
of 0.44.

## No implied claims

The application-layer sharing design is not hard VRAM isolation or a
virtual GPU exposed to arbitrary CUDA containers. NVIDIA license/model
license review, formal FTO, source publication approval, actual model
benchmark and physical cluster disaster recovery are distinct gates.

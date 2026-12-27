# Verified single-card CUDA path — 2026-12-27

**Result: 11/11 checks, five exact CUDA receipts.** GPU Fabric 0.33 ran
on a disposable data-center VM assigned one NVIDIA A100 80GB PCIe on
2026-12-27 UTC. This is the supervised single-machine application PoC,
not a production Kubernetes deployment or a hardware performance benchmark.

| Setting | Observed |
|---|---|
| Device | A100 80GB PCIe, 81,920 MiB, compute capability 8.0 |
| NVIDIA driver | 570.195.03; nvidia-smi reported CUDA 12.8 support |
| Actual runtime | PyTorch 2.14.1+cu126, CUDA 12.6, Python 3.12.3, x86_64 Ubuntu 24.04.3 |
| MIG | Disabled; no existing compute processes or MPS server observed before test |
| Ledger | Dedicated localhost PostgreSQL 16.16; psycopg 3.3.11 |
| Workload | Five small reference matrix jobs with checked results, duplicate requests and per-worker completion counts |
| Tenancy | Cross-tenant receipt rejected, quota and RBAC checks passed |
| Worker process loss | Only the test's own idle Worker was terminated; offline in 19.991 s |
| Worker and Hub restart | New session; old session rejected; prior results preserved; new jobs succeed |
| Total duration | 36.21 s (test only; excludes environment provisioning) |
| Cleanup | Temporary PostgreSQL schema was empty afterward; GPU returned to 0 MiB use; VM terminated |

Evidence: [Sanitized result](evidence/a100-2026-12-27.json),
[runtime inventory](evidence/a100-runtime.json),
[exact wheel lock](evidence/a100-torch-cu126.lock),
[tested source hashes](evidence/a100-tested-source-manifest.json).
The result is a projection of the original remote JSON with GPU UUID hash
removed; its original SHA256 is recorded. Files were retrieved from the
test VM via SSH and digest checked. The original result and audit are
retained separately by the maintainer. Data is historical evidence, not
dynamic CI status or certification. The 27-input tested manifest and
current 0.38.1 source candidate share **19 identical inputs**, including the
Worker, ledger and CUDA backend. The differing inputs are THIRD_PARTY_NOTICES.md,
gpu_acceptance.py, hub.py, gateway.py, api_contract.py, worker.py, dashboard.html and telemetry.py. The new scheduler and gateway
identity logic have only local validation. The original real A100 result
remains historical; the revised acceptance
validator has not been rerun on a real GPU. The included supervised runner
checks the new candidate's own manifest.

## Reproduce (operator-controlled isolated test VM)

This requires prior authorization for a dedicated whole-card
data-center NVIDIA GPU, a reviewed driver/runtime license and a clean
test VM. Do not use a shared consumer GPU, MPS/MIG/time slicing, a production
database, or expose the local API publicly. An authorized operator should
verify the GPU allocation and actual UUID separately. Do not substitute
a simulated device or supply an expected UUID from an unrelated machine.

On Ubuntu 24.04 x86_64 with Python 3.12, a compatible driver and a
dedicated local PostgreSQL database named `gf_poc_...` listening at
127.0.0.1 only, create a private Python environment. Use the previous
wheel lock **only** for this matching runtime and after current security
and license review. Wheels are downloaded from their official upstream
hosts, not redistributed here.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install --only-binary=:all: --require-hashes \
  -r requirements-ha-linux-amd64-py312.lock
python -m pip install --no-deps --only-binary=:all: --require-hashes \
  -r docs/evidence/a100-torch-cu126.lock
python -m pip check
```

Confirm the actual CUDA smoke test. Store the disposable PG connection
string securely in the environment variable `GF_POC_DISPOSABLE_PG_DSN`;
do not commit a password. Set `APPROVED_NVIDIA_GPU_UUID` to the verified
device UUID. Then run:

```sh
python run_single_card_poc.py --mode real-cuda \
  --confirm-dedicated-test-environment \
  --confirm-exclusive-licensed-gpu \
  --expected-uuid "$APPROVED_NVIDIA_GPU_UUID" \
  --postgres-env GF_POC_DISPOSABLE_PG_DSN \
  --confirm-disposable-postgres
```

CPU-only rehearsal uses `--mode cpu-rehearsal --confirm-dedicated-test-environment`;
it is not CUDA or production evidence.

## Limits and next qualification gates

- Real GPU Worker and local PG are verified, not a GPU-enabled Kubernetes
  Pod or the 1–128-card physical scheduling scale. Multi-host, device
  plugin and runtime image, physical fault domains, SSO, and independent
  production storage still require qualification.
- The test terminated the already idle test Worker, not an in-flight
  GPU task or a physical server/power supply. The 19.991 s is a single
  observed timeout, not an SLA, RTO or throughput figure.
- Matrix computation and receipts do not prove vLLM production performance,
  hard VRAM isolation, arbitrary CUDA container slicing, transparent
  graphics memory swapping, automatic KV cache migration or distributed
  training. Original source licensing does not establish FTO or rights to
  distribute CUDA, driver, dependency or model artifacts.

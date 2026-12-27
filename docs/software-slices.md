# Experimental software-isolated application slices (0.36)

TensorKeel still owns **one physical CUDA device per trusted parent Worker**.
A software slice is an explicitly owned execution context with a configured
memory-estimate budget, work-unit count and batch job limit. It is not a
virtual GPU device or a hard hardware partition.

## Architecture and scope

- An approved whole card has one immutable layout: physical capacity, reserve,
  and up to 16 unique slice IDs / tenant owners. The control plane rejects
  oversubscribed layout, duplicate owners, unsupported profile and mismatched
  tenant trust domains; a slice-only tenant cannot fall back to an ordinary
  Worker. Scope starts with the existing bounded `matmul` profile only.
- Hub independently checks each job and aggregate lease reservations before
  allocation, applying per-tenant slice eligibility/caps before the bounded
  SQL queue window. Existing global tenant/organization quotas, fencing and
  receipts remain. Only an authenticated Worker receives slice IDs and layout
  digest; the tenant cannot choose a slice via payload. Parent/Hub layout
  digest mismatch refuses registration. This is config consistency, not
  cryptographic hardware/software attestation.
- One disposable child process per active slice per claimed lease; each has
  a separate pipe and no tenant-provided code, arbitrary tensors or CUDA API.
  Child independently verifies the exact assignment, budgets and shapes.
  Parent can operate distinct slices concurrently, including independently
  shaped matrix batches (normal GPU context
  scheduling may serialize actual device work). No extra physical GPU
  registration, driver modifications, cross-slice GPU tensor IPC or spill.
  A child failure/time limit yields failure only for its own assigned jobs.
  Completed jobs on other contexts can still be committed; next lease can
  start a new child. Parent heartbeat/lease fencing and physical-card fault
  quarantine still affect the whole card. Child watchdog exits if the
  original parent dies. Same UID trusted child is **not** an untrusted
  process security sandbox; tenants never execute arbitrary scripts.
- CUDA child requires exactly one exclusive, reviewed NVIDIA device,
  configured memory reserve, whole GPU UUID, matching NVML total, no MIG /
  detected MPS/other compute clients, and exact child context generation.
  It uses the public PyTorch caching-allocator cap, verifies the applied
  fraction and checks the observed allocator reserved peak. See
  [PyTorch allocator documentation](https://docs.pytorch.org/docs/stable/generated/torch.cuda.memory.set_per_process_memory_fraction.html)
  and [NVIDIA CUDA context time sharing](https://docs.nvidia.com/cuda/archive/12.4.0/cuda-c-best-practices-guide/index.html).
  Separate CUDA contexts are not independent GPU engines, and the allocator
  cap does **not** constrain all driver, library, peer or non-PyTorch memory.
  Host operator must independently verify MPS is not active outside the
  local PID namespace and that the whole device is exclusively assigned.
  An unrecoverable device reset/fault can impact every software slice.
- Existing K8s renderer emits an immutable per-parent layout ConfigMap and
  read-only mount, still requests exactly **one** `nvidia.com/gpu`, selects
  non-sharing and non-MIG nodes, and requires TLS for CUDA. The CPU/RAM
  resource estimates account for separate Python processes and require
  measurement. No plugin advertises extra GPU devices; no virtual CUDA API.
  The four-language device UI displays configured software slices as such,
  not hardware capability. No live Kubernetes/real CUDA run of this version.
- Default off; old non-slice policies hash the same. Enabling requires a
  coordinated trusted layout/config change. Commercial mode refuses this
  experimental feature; no patent FTO or third-party rights claim.

## Local actual execution test (no GPU)

```sh
python3 slice_demo.py --inject-local-child-failure
python3 -m unittest discover -s tests -p test_software_slices.py -v
```

The demo starts a loopback HTTP server, one durable SQLite ledger, one
fixture parent and four actual child subprocesses. It checks exact matrix
receipts, idempotency, distinct process IDs, 12 cross-tenant receipt denials,
kills one disposable child only, commits results from three healthy slices,
and runs a new job in the failed slice. CPU fixture budgets are reservations,
not physical RAM limits. No GPU, hardware or model performance claims.

## Example operator config (not deployment approval)

[CPU fixture layout](../deploy/software-slices.cpu-layout.example.json) and
[illustrative A100 80GiB layout](../deploy/software-slices.cuda-layout.example.json).
Four 15GiB allocator caps, 16GiB reserve and 4GiB unassigned slack
illustrate a possible 80GiB card configuration. The reserve is estimated and must be
qualified for actual runtime and context overhead; it is not a proof of
safe physical enforcement, nor a claim of four 15GiB vGPUs.

For a disposable reviewed CUDA environment, configure each matching tenant
with `software_slice_only: true`, fair `matmul` profile, and the parent Worker
with the exact same `software_slices` layout in Hub config. Keep tenant
credentials secret and mount just this layout on the reviewed Worker. Use
HTTPS and the existing Worker CLI `--backend cuda --slice-layout /approved/layout.json`
with its approved single-card allocation. CUDA image requires the reviewed
Python/PyTorch runtime, nvidia-smi and ps; no unreviewed GPU packages.
Static Helm config rendering is covered; actual image builds and cluster
device allocation must be verified separately.

Before production: actual GPU context count, allocator-limit overflow and
recovery, real per-slice correctness, memory/driver overhead, GPU fault
propagation, throughput and p95 under load, isolated container/host security,
real PG and K8s, and commercial FTO. No independent vLLM model processes
are included yet; model resident-memory/KV budgets are a separate next
workstream. No transparent memory migration, MPS/MIG, HAMi or hardware
slice claims.

0.37 extends with separately reviewed, experimental [model slices](vllm-software-slices.md); original 0.36 CPU/matrix behavior remains.

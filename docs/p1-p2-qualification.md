# 0.42 technical preview: operator capability and qualification
This is not a production release or a guarantee of physical GPU isolation.

## Operator surface
- **Overview**: authenticated read-only /admin/ops-overview prioritizes faulted/offline/drained Workers and profiles with queued work but unavailable capacity; a median pairwise slope projects net queue jobs at 15 and 60 minutes only with 10+ fresh consecutive samples and stable online Worker count. Changing live state suppresses the projection. A single-node-loss count refers to configured/reported online Worker slots, never hardware attestation, GPU sizing or the dedicated inference pool.
- [Signed controlled-trial node admission](node-admission.md), [durable request affinity and cold warmup](kv-affinity.md), [fault domain fencing and recovery](resilience-runtime.md), [distributed whole-GPU acceptance jobs](distributed-runtime.md). Dashboard supports four languages, read-only operations and reviewed signing; CLI handles the explicit lifecycle. These modules do not share GPU memory, intercept CUDA, create a transparent virtual GPU, or migrate a running model process.
- Multi-node native NCCL code is a bounded acceptance workload (AllReduce), not an arbitrary distributed inference engine, storage migration or physical RDMA performance result. No auto TCP fallback for the GPU data path. Do not overlap the same physical GPUs with non-cooperating schedulers or other pools.

## Source and runtime release gates
Run independently on the exact archive:
1. **make smoke**, set disposable PostgreSQL DSN for DB tests; real S3Proxy/Kubernetes API labs are optional explicit isolated runs. Test using the extracted source, not a different checkout.
2. **python dependency_advisories.py --check-public** queries public exact-version PyPI metadata (name/version only), compares locked wheel hashes against non-yanked releases, refuses missing records or active advisories. Not an OS/base/GPU OCI vulnerability scan or legal opinion.
3. **python package_source.py --version 1.0.0-rc2 --output <path>**; build twice, compare SHA-256; **python verify_release.py <path>**; local Git index **repository_check.py** after reviewed staging.
4. Require current-version hosted CI, actual independently built CPU/GPU/serving/distributed OCI images and versioned SBOM + fresh vulnerability database scans. A static Docker COPY check and historical scans do not meet this gate.
5. Run node admission and distinct-GPU acceptance stages at 1, 2, 8 and 128 physical devices, actual NCCL interconnect checks and workload-specific SLOs. Exercise real Kubelet/device plugin/CNI/storage and cross-domain outage. A 16x8 cluster cannot keep all 128 available after losing an eight-card node; capacity or service target must account for N+1/multiple simultaneous failures.
6. Review Apache-2.0 original source and all third-party notices, licenses and patents for the actual image distribution, CUDA/NCCL/PyTorch/vLLM/SGLang/llama.cpp, NVIDIA driver and card deployment terms, model weights, optional storage components and jurisdictions; see LICENSE.REVIEW.md. Legal clearance requires independent review, not a scanner result.

No public repo push, runtime promotion or paid infrastructure use is implied by these commands.

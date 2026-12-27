# Independent vLLM software slices (0.37 experiment)

One trusted parent owns an entire physical GPU. Each configured tenant slice
receives its **own vLLM process group, model weights, approved local tokenizer,
fixed KV pool and private engine endpoint**. This release supports a single
reviewed model/profile per card, with independent instances per tenant. It does
not yet support heterogeneous model identities across slices of a card;
that requires multi-profile placement and reviewed memory profiles. Generation
is non-streaming only; streaming requests to these slices are rejected.
No GPU virtual devices, MPS/MIG, HAMi, CUDA interception, transparent swapping,
cross-tenant prefix/tensor sharing, or arbitrary model execution. Commercial
mode rejects this experimental feature.

## Capacity contract

Use an operator-reviewed layout, for example
[illustrative non-runnable vLLM layout](../deploy/software-slices.vllm-layout.example.json).
Replace placeholder manifest hash, exact tokenizer subpath, profiled
model/KV/workspace assumptions, approved card total and safety margin before
use. The memory_mib field covers the **sum** of model resident estimate,
fixed KV pool and workspace estimate; summed slice caps plus whole-card
reserve must fit approved capacity. A separate request estimate (at most 80%
of per-slice configured KV bytes) is used for Hub and private executor
admission; neither model weights nor workspace may be counted as KV capacity.
There is no memory borrowing or oversubscription. Idle slices release their
processes but keep their static reservation; unrelated tenants cannot take it.

The vLLM command uses --kv-cache-memory-bytes, --max-model-len,
--max-num-seqs, TP/PP=1, eager mode, safetensors-only load, fixed private
socket, no prefix sharing, and disables extensible KV cache. No CPU offload.
See [official engine arguments](https://docs.vllm.ai/en/stable/configuration/engine_args/)
and [Unix socket serving option](https://docs.vllm.ai/en/stable/cli/serve/).
Explicit KV bytes override automatic GPU utilization setting; we do
**not** pretend both are independently enforced hard GPU memory caps.
Weights/workspace remain estimates. At initialization verify the entire
model tree against the approved SHA256 manifest and ensure the model mount
is read-only; tokenizer and budget settings must match Hub's manifest
contract. Before new engine start, check exclusive device identity/free
memory covers slice plus reserve; after readiness and around lease execution,
check observed card reserve. This is a conservative snapshot, not a hard
per-process GPU memory/compute boundary. GPU faults can affect multiple
slices. Actual CUDA/vLLM startup behavior, selected runtime flag compatibility
and real overhead are **not verified**. Incompatible runtime fails closed;
do not remove safety settings to make a test pass.

## Lifecycle and security

- Per-slice lazy startup, owned wrapper/process group, serialized startup and
  readiness (health + matching served model alias). A per-lease time budget
  bounds normal startup/request waits; actual long initialization and backend
  cleanup need real lab qualification. No automatic replay of uncertain
  inference requests.
- Other healthy slices can finish when an instance fails. A new lease
  recreates the failed slice; optional positive --slice-idle-seconds reclaims
  idle engines one per heartbeat, never an active instance. Default 0 keeps
  engines warm. Static ownership remains. Operator telemetry shows
  cold/starting/ready/busy/failed/blocked and generation; Hub excludes blocked
  slices.
- Terminate only owned live process groups; if cleanup unconfirmed,
  block before restart rather than signal an unverified stale PID. A killed
  wrapper/driver hang may need manual host recovery. Wrapper checks parent
  death and terminates own process group. Device-exclusive deployment and
  actual cleanup/VRAM release remain necessary.
- Real private engine only via Unix socket under mode-0700 directory, no
  published ports. No token inherited, offline model flags, approved local
  safetensors. Tenants cannot supply engine options/model paths or code.
  Same-UID trusted services are not hostile VM/OS isolation.
- Static renderer still requests one physical GPU, TLS, immutable layout
  ConfigMap, reviewed read-only mount and manifest, conservative host
  CPU/RAM sizing. No live Kubernetes, actual GPU image build or fresh scan.
- Rights, licenses and market-specific FTO remain independent gates.

## Local acceptance

    python3 -m unittest discover -s tests -p test_model_slices.py -v

Local sandbox refuses AF_UNIX socket creation. Dependency-injected test
fixtures therefore use independent **actual loopback HTTP** engine processes;
production code retains private Unix socket with no TCP fallback. Validate
Hub HTTP, distinct process identities, exact model alias, results, idempotency,
cross-tenant access denial, abrupt process failure, independent recovery,
idle recycling, blocked cleanup, streaming refusal, budget/manifest mismatch
and static Helm/image entrypoint. No model/GPU/actual Unix transport claim.

Next hardware pilot: dedicated licensed whole NVIDIA card, immutable
reviewed vLLM image and local model. Run two slices, capture per-process
GPU memory, real TTFT/P95/Goodput, start/reclaim memory changes, OOM and
fault behavior. Then scale; never infer hard isolation from fixture tests.

0.38 adds explicit [heterogeneous per-slice model profiles](heterogeneous-model-slices.md); original single-model format remains supported.

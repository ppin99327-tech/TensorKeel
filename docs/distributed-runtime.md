# Native whole-GPU NCCL group runner (P1)

This is an explicit operator-only, bounded native collective acceptance
workload: 1–128 whole GPUs, one process per GPU, one process group across
one or more NVIDIA hosts. It complements the existing RDMA inventory and
dedicated single-GPU engines. It is **not** distributed vLLM/SGLang model
serving, a transparent virtual GPU, a gang scheduler integrated with every
other workload, or GPUDirect certification. No HAMi, MPS, MIG, CUDA hooks,
remote shell, automated cluster changes or external model download.

## Compatibility and requirements

Review the exact driver/CUDA/Torch/NCCL versions, supported GPU compute
capability, networking and device-plugin versions before building.
See [PyTorch distributed](https://docs.pytorch.org/docs/stable/distributed.html)
and [NCCL environment variables](https://docs.nvidia.com/deeplearning/nccl/user-guide/docs/env.html).
The CUDA/NCCL runtime must already be installed in an operator-approved
immutable base. Each process receives one GPU UUID and initializes an actual
NCCL process group, performs a bounded CUDA all-reduce and validates every
element. A host-local group uses NCCL local transport with IB disabled; the
multi-node path requires InfiniBand or RoCEv2 and forces NCCL's IB network
module, exact reviewed HCA port and bootstrap interface. RoCEv2 also
requires an explicit GID index matching local sysfs.

The current release has **not** been run on any physical multi-GPU group.
The 128-slot test is synthetic planning, not hardware, latency, bandwidth
or production scale proof. No CPU/Gloo test is represented as NCCL. Actual
NCCL data-channel logs corroborate IB selection; they do not establish
GPUDirect, NVLink or physical switch bandwidth.

## Build reviewed rank image (operator)

Use a restricted local build environment, no registry egress, no mutable
tag substitution. The base must already contain the approved CUDA-enabled
Torch/NCCL stack, Python, and NVIDIA runtime tools. For a real release,
apply the existing OCI provenance/SBOM/vulnerability gate to the final
image, review its digest and signatures, and use the final manifest digest
(not the base digest) in the scenario.

```sh
docker build --network=none --pull=false --platform linux/amd64 \
  -f deploy/images/Dockerfile.distributed \
  --build-arg BASE_IMAGE='reviewed-registry/torch@sha256:<digest>' \
  --build-arg TORCH_VERSION='<exact-installed-version>' \
  -t gpu-fabric-nccl-runner:local .
```

This overlay has no package install or model execution at build; exact
Torch distribution metadata is checked. Driver, CUDA, NCCL and NIC runtime
still require real hardware acceptance. The Dockerfile is unbuilt here.

## Scenario and admission

Create an operator JSON scenario using the existing `rdma_fabric.py discover`
inventory format, reviewed fabric approvals, ready physical UUID slots and
a fresh Kubernetes NodeList. The required keys are:

- `inventories`, `approvals`, `slots`, `request` and `kubernetes_nodes`,
  using the existing `rdma_fabric.plan_group` contracts.
- `deployment`: name (unique DNS label up to 34 chars), namespace,
  immutable reviewed `image`, `mode` (kubernetes or host),
  `rendezvous_ip` (private RFC1918), `rendezvous_port` (1024–65535),
  `node_interfaces` mapping each selected node to
  `{"socket_interface":"eth0","gid_index":null}` (integer GID for RoCE),
  `elements` (1–16 Mi float32 elements), `iterations` (1–100) and
  `timeout_seconds` (30–900).
- For one host, request transport tcp and min_nodes=max_nodes=1 (NCCL
  will choose available local P2P/shared memory path). On multiple hosts
  explicitly request infiniband or rocev2, min_nodes at least 2, one approved
  fabric ID and each selected node's reviewed compatible HCA port. Kubernetes
  requires an explicitly named RDMA extended resource. The selected port
  must be eligible for every assigned GPU on that node. Mixed physical HCA
  assignments on one node are rejected.
- Set the private rendezvous IP to a reviewed available Service ClusterIP
  (inside the cluster's Service CIDR) or, in host mode, the first selected
  node's approved private bootstrap address. Every participating Pod/host
  must be able to reach it through the approved isolated lab network.

```sh
python distributed_runtime.py plan --scenario scenario.json --output plan.json
python distributed_runtime.py reserve --scenario scenario.json --plan plan.json --db private-group-ledger.db
python distributed_runtime.py render --plan plan.json --db private-group-ledger.db --output group.json
```

Admission requires a fresh nonfixture plan (15-minute inventory freshness)
and reproduces the exact plan from the scenario. The local SQLite ledger
atomically claims all GPU UUIDs, preventing overlapping plans in that
ledger even under simultaneous reservation. No autoexpiry/reclaim of a
running group's reservation; ambiguous/failing jobs retain their claim.
The database is operator-managed, local and single control-plane scope.
This does not reserve GPUs against other schedulers, external workloads,
different databases, other control planes or non-cooperating host
processes. Stop conflicting workloads and reconcile the actual device
plugin before admission. No tenant access to this tool or ledger.

## Kubernetes native execution

The rendered manifest is an explicit per-node Job list with immutable plan
ConfigMap, rendezvous Service, group-only NetworkPolicy, GPU and RDMA
extended resources, exact hostname selectors, non-root containers, no
privilege escalation, no service-account token, bounded scratch/shared
memory, no retries and hard job deadlines. It uses one Job per node (each
launching its own local rank processes). This is not an atomic Kubernetes
gang placement: some Jobs may schedule before others, and a failed
allocation is handled by bounded rendezvous/rank deadlines. The runtime
validates the exact visible whole-GPU UUID set because a normal Kubernetes
device plugin may not allocate the planned GPU IDs; a mismatch fails rather
than silently changes the roster. Operator must map the RDMA extended
resource to exact HCA and verify pod-visible interface/GID and device
permission. RDMA traffic may bypass ordinary NetworkPolicy enforcement;
independent VLAN/fabric segmentation and peer isolation are mandatory.

Review the manifest and run only on the authorized isolated cluster:

```sh
kubectl apply --dry-run=server -f group.json
kubectl apply -f group.json
kubectl -n gpu-lab get jobs,pods -l gpu-fabric.io/distributed-group=YOUR_GROUP
# Retain each Job's terminal logs as individual node reports:
kubectl -n gpu-lab logs job/YOUR_GROUP-node-0 > node0.json
kubectl -n gpu-lab logs job/YOUR_GROUP-node-1 > node1.json
python distributed_runtime.py evidence --plan plan.json --report node0.json --report node1.json
kubectl delete -f group.json --wait=true
# Independently confirm all ranks/Pods/containers really stopped before release:
python distributed_runtime.py release --plan plan.json --db private-group-ledger.db \
  --confirm all-rank-processes-and-pods-stopped
```

Do not release after an ambiguous delete or an unreachable node. Quarantine
its cards until the site operator independently confirms processes stopped.
The runner never automatically applies or deletes Kubernetes objects.

## Host execution alternative

Only on each authorized pre-isolated host/container with the exact visible
GPU allocation, private bootstrap network, trusted administrator and same
approved plan bytes, run locally:

```sh
python distributed_runtime.py run-node --plan plan.json --node YOUR_NODE \
  --output local-evidence.json --acknowledge approved-isolated-gpu-group
```

Run all selected nodes within the fresh plan window. The process validates
the whole GPU roster and relevant sysfs state, launches rank children
without arbitrary inherited NCCL/proxy settings, enforces timeout, kills
all local ranks on first failure or stop, and emits reports only after all
local ranks succeed. The host path has no SSH fanout and assumes operator
enforced exclusive reservation across hosts. Rank debug files are temporary
and not published; reports retain their hashes and observed channel flags.
There is no auto fallback or retry after group failure.

## Evidence gates

* Local test coverage: actual CLI planning/reserving/rendering/releasing,
  atomic concurrent overlap rejection, 1/8/128 synthetic placement, local
  GPU/HCA/GID contract fixtures, rank-report integrity and fallback rejection.
* Real GPU: unavailable here (including PyTorch/NCCL installation). The
  actual `rank_execute` path invokes PyTorch native NCCL GPU collectives
  only, never substitutes CPU. Actual image build, cluster Job scheduling,
  GPU dispatch, RDMA channel, error recovery and full distributed inference
  are unverified.
* Reports are operator-collected, not cryptographically hardware-attested.
  The aggregator checks exact group/rank/GPU identity, correct collective
  count and bytes, consistent results and (for RDMA) at least one reported
  IB data-channel link per participating node, no Socket data-channel
  fallback. It does not set GPU independently verified, physical RDMA
  verified or GPUDirect verified flags. Separate switch/HCA counters,
  GPU direct telemetry and independent physical fault-domain experiments
  are required for those claims.
* No distributed model serving engine, automated multi-node deployment
  of models, heterogeneous engine compatibility, real 128-GPU readiness or
  production SLA is established by this bounded native collective probe.

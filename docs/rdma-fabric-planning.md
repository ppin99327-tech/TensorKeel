# Cross-node fabric inventory and advisory group placement

TensorKeel adds a read-only Linux RDMA fabric inventory and topology-aware
whole-GPU group planner. This is the foundation for cross-node networking,
**not a native RDMA transfer or NCCL/distributed GPU runtime**. The trusted
Worker application architecture remains unchanged; no arbitrary CUDA
interception, MIG, MPS, HAMi, or transparent memory virtualization is used.

## Collect independent observations

On each explicitly approved Linux compute host:

```sh
python rdma_fabric.py discover --node node-name > fabric-node.json
```

Default discovery reads stable Linux sysfs attributes: NIC name, carrier,
operstate, rate, MTU, PCI BDF and NUMA location; InfiniBand HCA/port state,
physical state, link layer, rate, associated GID type and netdevice; and
when available fixed read-only `rdma -j link show` and `nvidia-smi --query-gpu`
queries. GID/IP/MAC values are deliberately not emitted. GPU UUIDs, memory,
PCI and NUMA location are obtained from the physical GPU inventory, not
worker slot names.

Local InfiniBand eligibility requires active physical LinkUp and nonzero
GID; RoCE v2 additionally requires a nonzero RoCE v2 GID mapped to an up
NIC with carrier. Missing rate, PCI identity, disabled transport, missing
GIDs, stale or malformed evidence fail closed. A virtual/container host can
hide physical interfaces, so no observation is not proof that no NIC exists.

The local validation host returned no visible NIC, RDMA port or NVIDIA GPU,
and the RDMA tool query failed. This is a negative local observation only.
Fixture detection and plans are explicitly marked synthetic.

## Operator-owned fabric review snapshot

Make a private, regularly refreshed observation file. Do not allow tenants
to submit or change local topology labels or this file. Each report is
the actual `discover` result with its original timestamp, node name and
`source: linux_local_readonly` (or separately collected
`operator_independent_linux` observations under operator provenance).

```json
{
  "inventories": ["replace with complete observed reports, not strings"],
  "approvals": [
    {
      "node": "node-a",
      "port": "mlx5_0/1",
      "fabric_id": "compute-fabric-a",
      "transport": "rocev2",
      "approved": true
    }
  ]
}
```

The fabric ID is an operator-verified common network partition/segment
identity. It must not be inferred from a device name, link speed, subnet or
GID. The same approved transport and fabric must exist on every selected
node; this review does not establish actual connectivity or switch settings.
Production file loading is bounded at 4 MiB, rejects duplicate JSON fields,
fixtures, unexpected/malformed fields, unknown/duplicate approvals,
inconsistent positive capability, repeated physical GPU UUIDs, timestamps
older than 900 seconds or in the future, and unsupported proof claims.
This does not authenticate a file writer: protect its owner, directory and
update path and independently verify machine provenance.

## Group plan (read-only)

Pass reports, explicit approvals, current approved ready physical slots and
a request to `plan_group`. Example schema for the offline CLI:

```json
{
  "inventories": [],
  "approvals": [],
  "slots": [
    {
      "node": "node-a",
      "gpu_uuid": "GPU-00000000-0000-0000-0000-000000000001",
      "state": "ready",
      "profile": "llm",
      "trust_domain": ""
    }
  ],
  "request": {
    "gpus": 2,
    "profile": "llm",
    "trust_domain": "",
    "transport": "rocev2",
    "fabric_id": "compute-fabric-a",
    "min_nodes": 2,
    "max_nodes": 2,
    "min_rate_gbps": 100,
    "require_same_numa": true
  }
}
```

UUID and inventory entries are placeholders, not runnable observed
evidence. `python rdma_fabric.py plan scenario.json` returns exit 2 for a
well-formed infeasible plan. The planner considers 1–128 independently
identified physical GPUs, ready matching profile and trust domain, reviewed
active InfiniBand/RoCE v2 ports above a minimum local link rate, min/max node
count, and optional same-NUMA GPU/NIC affinity. It deterministically prefers
fewest nodes consistent with required cross-node spread and eligible capacity,
then local NUMA placement. TCP plans deliberately perform no RDMA qualification.
There is **no** fallback from requested RDMA to TCP and **no** automatic GPU
lease, reservation, tenant job, gang admission, workload scheduling or changes
to devices. A separately reviewed integration supplies actual idle schedulable
whole-GPU slots; reports may become stale even while the plan is being viewed.

For optional Kubernetes advisory fragments, explicitly supply
`request.rdma_resource` such as `rdma.example.com/hca` (the exact preinstalled
device plugin's resource name) and `kubernetes_nodes`, a recent read-only
NodeList JSON from an approved cluster. The gate requires Ready schedulable
nodes, hostname labels, integral advertised GPU and RDMA resource quantities,
and selects one reviewed port per participating node. It returns matching
resource requests/limits and node selector examples only. Advertised
allocatable is not free capacity and the device plugin's actual allocation
and GPU/NIC binding must still be independently verified; taints, affinity,
admission, topology manager, CNI and multi-network arrangements need their own
checks. It does not install or modify any device plugin, node label, pod,
resource capacity or Kubernetes object. Review existing resource names,
network policy and resource deployment separately.

## Next real transport acceptance

A protected staging lab must independently verify two distinct real hosts,
supported NVIDIA GPU and NIC/driver combination, lossless/network
configuration as required, permissions, approved communication provider,
actual peer connectability, transport-specific transfers and measured
latency/bandwidth, safe cancellation, fallback policy, error handling, and
app-level distributed execution. A locally active HCA/port or advertised
extended resource does not prove physical connectivity, GPUDirect RDMA,
multi-host GPU memory access, NCCL collectives or real performance. All plan
responses retain explicit false verification flags, including
`distributed_execution_supported: false`.

Primary references: [Linux kernel stable sysfs ABI](https://docs.kernel.org/admin-guide/abi-stable-files.html);
[Kubernetes device plugins](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/);
[Kubernetes extended resource accounting](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/).

### Bounded host-memory transfer rehearsal

The preflight can generate two manual commands for an operator-authorized
two-host private network, using the standard Linux rdma-core **rping** tool:

```sh
python3 rdma_link_test.py --server 10.0.1.2 --client 10.0.1.3
```

Substitute only your two actual approved host addresses. The generator does
not execute them or install drivers. Run the generated server command first,
then the client on the second host; the commands have a nonpersistent
listener, limited runtime/messages, explicit source/destination, and payload
validation. Prevent unauthorized access using an isolated lab network and
firewall. Confirm that both commands and every validated echo completed,
the selected route uses the intended HCA and device counter changes match.
A passing host-buffer test still does not establish GPU memory RDMA, NCCL,
or application-level multi-node GPU execution. See the official
[rdma-core rping man page](https://github.com/linux-rdma/rdma-core/blob/master/librdmacm/man/rping.1).

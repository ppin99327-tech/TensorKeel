# NVIDIA node discovery and reviewed inventory enrollment (P0)

The collector runs on an explicitly selected Linux NVIDIA host or VM. It
collects read-only evidence; it does not install drivers, execute remote SSH,
modify Kubernetes, start GPU compute, or automatically admit a worker to the
scheduler. A signed report is operator-reviewed observation, not hardware/TPM
attestation. A virtual machine, container or unknown virtualization mode cannot
prove the host's underlying physical hardware. Even `bare_metal_candidate`
remains an observation, not proof.

## Read-only discovery

```sh
# On an actual host, not a Worker Pod:
python3 node_enrollment.py discover-host --node node-a --revision 1 > report.json
# Optional explicit existing Kubernetes context, with read-only Node/Pod permissions:
python3 node_enrollment.py discover-host --node node-a --revision 1 \
  --kube-context reviewed-cluster > report.json
# Standalone read-only scheduler-facing view (not GPU UUID proof):
python3 node_enrollment.py observe-k8s --node node-a --context reviewed-cluster
```

Discovery uses fixed bounded `nvidia-smi` queries, reuses the existing
`deploy/collect_node.py` UUID/MIG validation, normalizes PCI bus locations,
driver versions and reported VRAM, and checks MPS process/environment markers.
`cuda_driver_max_version` is the maximum CUDA version reported by the driver,
not proof of a CUDA toolkit installation. `systemd-detect-virt` distinguishes
bare-metal candidate, VM, container and unknown. RAM totals/availability,
logical CPUs, root filesystem capacity and network interface state/MTU/speed
are observed. No hostname/machine-ID, MAC address, IP address, serial number,
process list, credentials, kubeconfig contents or raw command output is included.

Kubernetes observation executes only bounded `kubectl get node` and `get pods`
with explicit context and `spec.nodeName` filter. JSONPath projects only Node
UID, allocatable `nvidia.com/gpu`, Pod phase and GPU request/limit quantities;
no Pod names, labels, environment, secret references or YAML are retained.
The context is represented by a SHA-256 digest. Pod GPU request totals are
hints, not a scheduler capacity calculation: sidecar/init/overhead semantics,
other allocations and topology must be independently validated. A Kubernetes
GPU count that differs from the observed UUID count refuses enrollment.

Unavailable commands, invalid UUID, duplicate devices, enabled MIG, missing
hardware evidence, or oversized output fail closed. MPS observations and
container-only inventory cannot enroll. A host with no accessible NVIDIA device
returns `UNVERIFIED_OR_REJECTED` and exit 2, not a fabricated empty success.

## Trusted coordinator registration

On the coordinator, create a private local directory. Provision a distinct
high-entropy key per trusted operator with the organization's approved secret
manager; for a disposable local fixture only, generate a new random key in a
subshell. Keys are 32–128 random bytes encoded as hex in the named environment
variable (never put literal key values in a command, report, UI, or source).

```sh
mkdir -m 700 ./enrollment-state
# Trusted coordinator issues a short-lived challenge before collecting the report:
python3 node_enrollment.py challenge --registry ./enrollment-state/nodes.db \
  --node node-a --revision 1 --operator reviewed-operator > challenge.json
# Perform the actual host collection from the preceding section now.
# Operator inspects the actual report and explicitly signs the review:
python3 node_enrollment.py sign --report report.json --challenge challenge.json \
  --key-env GF_ENROLLMENT_KEY --confirm-reviewed-report > envelope.json
# Coordinator resolves that operator's configured secret independently;
# do not accept the secret from the enrollment request itself.
python3 node_enrollment.py register --registry ./enrollment-state/nodes.db \
  --envelope envelope.json --operator reviewed-operator \
  --key-env GF_ENROLLMENT_KEY --confirm-trusted-coordinator
python3 node_enrollment.py status --registry ./enrollment-state/nodes.db
```

The nonce is 256-bit random, one-use, valid for 120 seconds, bound to the
operator, node ID, next exact revision and collection time. HMAC-SHA256 covers
canonical strict JSON challenge and report; the coordinator verifies the
server-selected secret in constant time. Failed signatures, stale or replayed
challenges, node/revision mismatches, duplicate active GPU UUIDs across nodes, duplicate Kubernetes Node UID aliases,
MPS/MIG, container-only reports and conflicting Kubernetes GPU counts are
rejected transactionally. The current inventory supports up to 128 active
GPU UUIDs and 16 observed GPU devices per node. Old signed revisions persist
as immutable plan records; a new revision is explicit re-review, not an in-place
edit or automatic takeover. Under coordinator control, a new signed revision
can remove a GPU from an existing node before another node reports that UUID.

The coordinator SQLite registry is private, operator-owned, durable and local to
one POSIX filesystem. It uses a transactional unique active UUID index and
keeps the plan SHA-256 plus canonical reviewed inventory; operator HMAC keys,
raw auth tokens and raw command output are not persisted. This registry is **not**
a PostgreSQL/multi-Hub HA registry or a remote enrollment endpoint. Production
coordinator integration must authenticate the administrator, bind each operator
to its own stored secret, use an individually reviewed durable authority and
separately enforce worker enrollment, freshness, health, device authorization,
commercial/FTO and actual workload acceptance. Registered plans always report
`eligible_for_scheduling:false` and `physical_hardware_proven:false`.

## Verification scope

`python -m unittest discover -s tests -p test_node_enrollment.py -v` tests actual
bounded subprocess limits and durable local registry transactions, signed
report/nonce tampering, replay, stale data, duplicate UUIDs, revision history,
private-file permission, actual challenge/sign/register/status CLI execution, and
fixture-based NVIDIA/VM/Kubernetes observations.
The current local environment has no verified NVIDIA card, so actual host
collection fails closed; no live Kubernetes context was accessed without an
explicit review. Real hardware, VM passthrough consistency, K8s plugin/topology,
operator key management and enterprise registry HA remain separate gates.

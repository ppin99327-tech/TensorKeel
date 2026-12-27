# Controlled node trial admission and fleet acceptance gates

Inventory enrollment is not a scheduler permit. This opt-in, local-coordinator
workflow adds a durable, signed and revocable **controlled-trial review** on
an exact enrolled node revision and immutable posture policy. No new worker,
GPU workload, driver installation, Kubernetes scheduling or resource mutation
is performed by the admission controller. The legacy snapshot-only Hub remains
read-only. Even an approved trial always reports `eligible_for_scheduling:false`
and `physical_hardware_proven:false`; actual worker identity/fencing, live GPU
acceptance and the operator's deployment decision remain separate prerequisites.

## Policy and posture checks

The default policy checks: inventory age ≤300 seconds, no MPS/MIG, reviewed
host mode (physical candidate or VM, never container/unknown), minimum driver
major version 535, RAM 8 GiB, root disk free 10 GiB, 4 logical CPUs, at least
one up 1 Gbps interface, at least one observed GPU. These are default screening
thresholds, not universal vendor compatibility or license requirements. Supply
a reviewed policy JSON to replace them; it is hashed and fenced to each signed
review. For Kubernetes inventory, or when the policy requires Kubernetes,
collect a fresh observation: same context digest and Node UID, Ready, not
unschedulable, allocatable GPU equal to observed whole-card UUID count, and
sufficient unallocated GPU **request hint**. Kubernetes resource requests do
not prove physical allocation, plugin configuration, memory isolation or actual
availability.

Use an operator-approved isolated context, not an arbitrary external URL:

```sh
python3 node_admission.py observe-k8s --context reviewed-cluster --node node-a > posture.json
```

This command uses the enrollment read-only Node/Pod JSONPath queries plus a
bounded additional Node readiness/unschedulable observation; no resource,
credential, namespace, Pod name, or cluster contents beyond required projected
facts are stored. There is no automatic ongoing polling. Approval expires at
the earlier inventory/posture freshness deadline. Monitor posture and explicitly
revoke on a new fault, or rely on the short expiration; do not treat a recorded
review as a long-lived live readiness signal.

## Explicit signed trial approval and revocation

After completing inventory enrollment in `node-enrollment.md`, use the same
private registry and coordinator-approved per-operator HMAC secret. Never put
key material in a report, HTTP request or command line.

```sh
python3 node_admission.py challenge --registry ./enrollment-state/nodes.db \
  --node node-a --revision 1 --decision approve --operator reviewed-operator > admission-challenge.json
# For Kubernetes nodes, collect the actual read-only posture after challenge issuance.
python3 node_admission.py sign --challenge admission-challenge.json \
  --posture posture.json --reason 'reviewed resource and health posture' \
  --key-env GF_ENROLLMENT_KEY --confirm-reviewed-decision > admission-envelope.json
python3 node_admission.py register --registry ./enrollment-state/nodes.db \
  --envelope admission-envelope.json --operator reviewed-operator \
  --key-env GF_ENROLLMENT_KEY --confirm-trusted-coordinator
python3 node_admission.py status --registry ./enrollment-state/nodes.db
```

Omit `--posture` only for a non-Kubernetes inventory when the approved policy
permits it. For revocation, issue a challenge with `--decision revoke`, sign
with a bounded reason and no posture, then register. Status states are
`awaiting_review`, `controlled_trial_approved`, `revoked`, `expired`, and
`revision_changed`. The nonce is single-use with a 120-second lifetime and
binds node, exact revision, plan digest, policy digest, operator, decision,
and previous admission event. A queued older approval cannot resurrect a
revoked node. Only the SHA-256 of the operator reason is stored with audit
events; raw reason text and secret keys are not persisted. The private local
registry is not a replicated production authority.

The admin API integration can call the coordinator's `admission-challenge` and
`admission-transition` actions, resolving keys server-side from the existing
trusted operator mapping. Treat the `admission` status subobject as review
state only; it is never an automatic worker enrollment or placement input.

## P2 fleet gate: 1, 2, 8 and 128 GPU observations

Run deterministic **offline simulation** at each stage, no NVIDIA hardware or
credits required:

```sh
for n in 1 2 8 128; do python3 node_admission.py fleet-simulate --expected "$n"; done
python3 node_admission.py fleet-simulate --expected 128 --cards-per-node 8 --nodes-per-rack 4 --required-survivors 96
```

The simulated 128 cards on sixteen 8-card nodes have 120 surviving cards after
one node loss, and 96 after loss of a 32-card rack or power domain. A surviving
capacity requirement of 128 fails; the CLI exits 2 rather than reporting a
passing N+1 gate. These are synthetic distinct UUID and fault-domain planning
checks, not real fault-injection results.

For operator-supplied actual inventory and independently reviewed topology,
provide the existing `gpu_acceptance.py` inventory schema (node and observed
UUID/model/VRAM/MIG). Topology is an object keyed by every inventory node, with
explicit `rack` and independent `power` labels. Do not infer domains from
hostnames. A name allowlist covers common NVIDIA data-center families but does
not prove hardware identity, exact SKU support or license clearance.

```sh
python3 node_admission.py fleet-check --inventory reviewed-inventory.json \
  --topology reviewed-fault-domains.json --expected 8 --required-survivors 4 \
  --summary reviewed-gateway-summary.json
```

Optional completion evidence (`--before`, `--after`, `--submitted`) validates
coverage/counter consistency with the existing whole-card acceptance checker.
All supplied-file results remain `OFFLINE_OPERATOR_OBSERVATION_ONLY`; even
consistent offline counters never prove live execution. Unexpected/duplicate
GPU UUID, non-mainstream names, synthetic names in observed mode, enabled MIG,
stale/nonready CUDA gateways or inadequate survival capacity fail the gate.

Only an independently authorized and isolated **real** GPU test cluster should
run the separate `fleet-live` action. It uses the existing deterministic
matrix-result and per-worker completion coverage check. It requires explicit
reviewed inventory, fault-domain target, Hub HTTPS/loopback and distinct injected
admin and tenant credentials plus `--confirm-isolated-test-cluster`. It refuses
simulation and unmet fault-domain capacity before submitting any job:

```sh
python3 node_admission.py fleet-live --inventory actual-inventory.json \
  --topology actual-topology.json --expected 2 --required-survivors 0 \
  --hub https://reviewed-test-hub.example.invalid --ca reviewed-ca.pem \
  --admin-env GF_ACCEPT_ADMIN --tenant-env GF_ACCEPT_TENANT \
  --confirm-isolated-test-cluster
```

A live successful result can establish **gateway-reported execution coverage**,
not independent physical attestation, model performance, production isolation,
actual power/server/GPU fault injection, legal clearance or automatic scheduling.
No live GPU test was run for this non-GPU iteration.

## Actual non-GPU verification

```sh
python3 -m unittest discover -s tests -p test_node_admission.py -v
# With explicitly verified local Kubernetes v1.34.0 kubectl/API server and
# etcd 3.5.26 binaries in a directory (no existing context is used):
GF_NODE_KUBE_TOOLS=/reviewed/local/tools python3 -m unittest discover -s tests -p test_node_admission.py -v
```

The optional isolated test launches actual HTTPS Kubernetes API/etcd and real
kubectl in fresh temporary directories using ephemeral certificates. It creates
only CPU-lab synthetic Node status and Pending Pod facts (no kubelet, scheduler,
GPU plugin or running Pod). Read-only observation checks actual API Node UID,
readiness, allocatable count, GPU request hints; signed trial review, unschedulable
rejection and explicit revocation use the existing durable coordinator. A missing
binary skips only this optional lab; no false pass is reported. The default suite
also tests signed decision tampering, replay/fencing, expiration, revision change,
policy checks and deterministic 1/2/8/128 fixture capacity gates.

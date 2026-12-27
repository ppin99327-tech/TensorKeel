# P0 operations: 0.41.0

Four P0 workstreams are implemented as operator-approved code and testable
control-plane workflows. Do not interpret fixtures as hardware acceptance.
No HAMi, CUDA API interception, MIG/MPS or opaque GPU memory sharing. Only
reviewed NVIDIA dedicated whole-GPU engine pools. Static GPU Worker pool
must not use the same physical cards.

## 1. Actual autoscaling controller code

[Controller policy and state machine](serving-controller.md):
fresh same-generation queue/health observations, bounded min/max,
sustained high/idle threshold and cooldown; one wave, explicit private
coordinator state persisted before any side effect.

The serving_runtime.py operator CLI reads actual Deployments, Services,
NetworkPolicies, ReplicaSets, Pods and EndpointSlices in explicit reviewed
context and namespace. It verifies the expected template, owner, fixed
ClusterIP, Pod image identity and private model identity probe. No unknown
metrics are counted as zero. Scale choices require current healthy
observations and a separate reviewed whole-GPU dedicated pool.

Managed replicas are opt-in via the existing serving config. Example
fragment (replace the placeholder with actual reviewed identity):

    {"managed_replicas":{"replica-a":{"identity_sha256":"REVIEWED_RUNTIME_IDENTITY_SHA256","controller_id":"reviewed-controller"}}}

Derive identity from serving_controller.replica_identity(spec,replica)
for the exact reviewed spec and slot. Each managed slot needs a reserved
private ClusterIP identical to the router's configured connection pin and
TLS name. Keep approved runtime identity and router configuration
consistent on every gateway. Configuration changes require coordinated
review and a planned serving DB configuration migration (do not edit
the policy hash manually).

Managed gates start inactive. Every bind and gate mutation shares the
same serialized durable PostgreSQL ledger; a router snapshot can never
bypass the bind-time gate. Deny new admissions, wait for durable inflight
and uncertain requests to reach zero, then stop one replica. Approval,
identity, CAS revision and monotonic fence must match. An external apply
intent is committed BEFORE kubectl mutation; while applying, no activation
or another apply is allowed. Uncertain result stays held. Only explicitly
confirmed exact observed-state reconciliation releases an apply hold;
no automatic replay. Use exactly one coordinator per service; local journal
is not a multi-controller HA election protocol. New replicas are admitted
only after exact observed K8s ownership, ready template and private TLS
model identity checks, not merely a returned apply result. Cooldown and
minimum availability enforced.

After preparing reviewed state using serving_controller.py init,
use serving_runtime.py --help; default is read-only observation.
Only an authorized operator may add --execute and explicitly bounded
--ticks. The resulting loop can automatically execute a policy-authorized
single wave per tick on the reviewed cluster, never a shell or command
from browser. --reconcile-action-json and --confirm-reconcile-action
with --execute verify exact previous/desired observation and original
durable intent before clearing its blocked gate; controller journal
reconciliation is separate. A partial/mismatched observation remains held.

## 2. Model launch workflow

[Launch CLI and state](serving-launch.md) joins reviewed artifact verify,
optional shared repository publish, fixed private endpoint plan, one
authorized Kubernetes wave, exact image/service/Pod/EndpointSlice witness
and TLS/model probe before durable admission. It performs no model
downloads or controller writes by default. Authorized run uses a fixed
reviewed launch digest. Failed startup rolls back only when explicit
rollback policy, resource ownership and zero durable inflight/uncertain
work are established. Multiple gateways cannot dispatch a managed
replica before activation. Current one-command launch is a trusted
operator CLI; console shows progress and reviewed plan. GUI does not
remotely execute arbitrary kubectl. GGUF needs the separate reviewed
packaging artifact path, not a fake Safetensors conversion. Actual GPU
inference, cluster, multi-node and remote storage require acceptance.

## 3. Dedicated serving images

[Image preparation and compatibility matrix](serving-image.md): three
dedicated reviewed upstream runtime contracts (vLLM, SGLang, llama.cpp),
exact digest/version/driver/CUDA/compute capability checks, offline
verified build context, mount-only keys, one whole-card startup,
private loopback engine + bounded HTTPS bearer front end. New
gf-serving-image-v1 runtime contract lifecycle template selects fixed
image run and verify-artifact commands, format-specific model contract
and static ClusterIP. Legacy vLLM templates preserved for existing plans.
An OCI build and scan, real TLS GPU runtime and model launch need an
actual authorized engine environment. No upstream binaries or weights
are redistributed.

## 4. Node enrollment

[Node discovery and enrollment CLI](node-enrollment.md): read-only
NVIDIA host PCI/UUID/driver, CPU/RAM/storage/NIC; distinguish VM/container/
unknown from bare-metal candidate, read-only Kubernetes context with
node UID and allocatable resource. Short-lived challenge plus HMAC signed
operator-reviewed report, durable revision and duplicate UUID fencing
up to 128 total. Enrollment remains inventory only; never installs
a driver, changes GPU allocation, certifies physical hardware, or permits
arbitrary scheduling. Explicit scheduling admission remains independent.

Enable console read-only status with --node-enrollment-snapshot
(operator-created private snapshot via trusted CLI; report digest and
cardinality validated); alternatively opt in --node-enrollment-db and
--node-enrollment-keys (private local non-PG-only coordinator, mapping
operator to trusted secret environment variable; no raw HMAC key from
browser). Admin can issue challenge and submit signed envelope; viewer can
view reviewed inventory only. No scheduling mutation from registration.
Production PG-only gateway accepts snapshot projection, not embedded
SQLite coordinator. To display operational status use
--serving-controller-state and/or --serving-launch-journal with
operator-owned private read-only state; this does not start supervisors.

## Test scope

Run make smoke with isolated PostgreSQL test DSN. Focused suites exercise
actual file distribution, launch journals, transactional managed gates,
controller decisions and fake Kubernetes apply/observation with exact
identity and failure boundaries; read-only discovery fails when NVIDIA
is absent. Image packaging tests use source contexts and actual local
TLS/HTTP fixture, not real GPU images or drivers. The p0_browser_smoke
script exercises real browser, signed synthetic inventory registration
and controller journal readback. No paid GPU, live Kubernetes mutation,
real model inference, or container scan is claimed. Prior hosted CI
and historical CPU image scans are not current-build proof.

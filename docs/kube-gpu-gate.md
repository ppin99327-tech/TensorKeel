# Whole-card Kubernetes qualification gate

**0.33 source acceptance supplement.** This is an operator-controlled,
fail-closed observation and reference-workload tool, not an automatic GPU
operator or device-sharing layer. The **real A100 + PG VM** result is in
[a100-single-card.md](a100-single-card.md); the Kubernetes gate has **local
synthetic tests for every card count 1–128**, but no physical Kubernetes GPU
run yet.

## Why this gate exists

A healthy Pod or a reported GPU count alone is insufficient to call a system
GPU-qualified. The gate correlates the operator's independent host inventory,
Kubernetes Node capacity and allocatable, device plugin DaemonSet and live
Pod status, fixed immutable image references and CRI image IDs, actual
per-Worker Pod `nvidia-smi` visibility, Hub Worker identity/telemetry, and
PostgreSQL ledger. Optional small real jobs must also demonstrate positive
completion deltas from **every** approved Worker and reconcile the exact
successful count; successful aggregate results are insufficient.

Checks include:

- Unique host UUIDs, one whole card per single-container reference Worker Pod, matching Node and Pod resource
  requests/limits, no shared-resource or MIG allocation, no unexpected GPU
  requests on the selected nodes.
- Explicit simple static device plugin configuration, no dynamic ConfigMap
  manager, no node-specific sharing configuration, Ready DaemonSet and one
  Ready plugin Pod per selected node.
- Exact reviewed immutable repository@sha256 image and matching pullable
  imageID, stable UID/container/restart count before and after observation,
  no Worker privileged/host PID/network/IPC or hostPath, automount off; no manually overridden device visibility, envFrom, sidecars or init containers in the reference Worker.
- Actual Pod read-only visibility of precisely one physical GPU UUID, Hub
  binding/driver/model/VRAM matching, finite fresh telemetry, actual PG backend.
- Bounded opt-in workload, distinct credentials, independently cross-checked
  ledger day, positive per-worker deltas, no disappearing or changed
  unrelated counters. Stop on ambiguity, don't blindly replay.

## Prepare the disposable lab

Use a licensed NVIDIA data-center GPU environment isolated from customer
workloads. The operator supplies the cluster and independently confirms
whole-card allocation and host/runtime rights. The only supported device
plugin pattern for this automated gate is a *reviewed static* daemonset:
one plugin container with explicit
`--mig-strategy=none --device-id-strategy=uuid --fail-on-init-error=true`
(or equivalent explicit approved environment variables), image pinned by a
reviewed manifest digest, no external config, no envFrom, no config manager,
no per-node config label and no sharing. This narrow mode intentionally
fails closed on GPU Operator/Helm variants with opaque config files and
sidecars. Those need a separately reviewed effective-config validation
workflow before expanding the gate. Do not remove an active cluster's
configuration to satisfy this test. Set
`automountServiceAccountToken: false` on the static plugin and Worker labs
to avoid automatically mounted projected API credentials; the static
plugin must still have the vendor-required kubelet device plugin socket
mount. Device plugin deployment is the operator's responsibility.

Review upstream [NVIDIA device plugin configuration](https://github.com/NVIDIA/k8s-device-plugin/)
and [Kubernetes GPU resource rules](https://kubernetes.io/docs/tasks/manage-gpus/scheduling-gpus/).
Use the project's existing [deployment](deploy.md) and strict TLS network
policies. No new public endpoints, no service-account credentials in Worker
Pods, no unreviewed runtime/helper containers. The gate is intentionally not
a full cluster security audit; host local processes, hidden device mounts,
and out-of-band configuration require operator review.

1. Independently collect `deploy/collect_node.py --node ACTUAL_NODE_NAME`
   on each approved host; combine its output into `{"nodes":[...]}`. Here
   node names must be Kubernetes actual names and Hub enrolled node names.
   All cards of each selected node must be in scope. The 1/2/8/16/32/64/128
   ladder should be repeated for every real approved configuration.
2. Start the reviewed whole-card Worker deployment with PostgreSQL and TLS.
   Each Pod should request and limit exactly one `nvidia.com/gpu`.
   Wait for Ready and build a plan from actual Pod/node names, independently
   approved GPU UUIDs and immutable reviewed image references.
   Use [plan template](../deploy/kube-gpu-gate.example.json) as a schema
   example only; it contains fake names/digests, and must not be used as
   physical evidence. If the CRI reports a config digest instead of the
   pullable manifest reference, **stop**; establish a separately reviewed
   digest mapping rather than treating them as interchangeable.
3. Give a least-privilege operator account read access to Nodes,
   DaemonSet and all Pods on the **disposable cluster** (the competing-Pod
   check requires the cluster-wide snapshot) plus exec permission restricted
   to approved namespace Worker Pods. This script only executes a fixed
   `nvidia-smi` command and reads objects; it does not create, edit, delete,
   deploy, restart, reconfigure, or expose a cluster. Review the private
   kube context and certificate authority yourself.

## Run

Default live mode correlates observed data, with no job submission:
```sh
python3 kube_gpu_gate.py --plan approved-lab-plan.json --inventory lab-hosts.json \
  --context dedicated-lab --hub https://test-hub.example --ca lab-ca.pem \
  --confirm-dedicated-test-cluster
```
Set the Hub admin token in `GF_ACCEPT_ADMIN` in a secure environment,
not in the source or arguments. The live mode requires TLS; use the site's
approved private Hub URL and reviewed CA.

Only after a read-only pass and with a distinct reserved test tenant
credential in `GF_ACCEPT_TENANT`, submit a small reference workload:
```sh
python3 kube_gpu_gate.py --plan approved-lab-plan.json --inventory lab-hosts.json \
  --context dedicated-lab --hub https://test-hub.example --ca lab-ca.pem \
  --confirm-dedicated-test-cluster --execute --rounds 4 --concurrency 16 --timeout 120
```
The tool records Kubernetes server version and checks the cluster, actual
Pod `nvidia-smi` output and Hub before/after the workload, plus fixed GPU
Worker completion delta. Qualification only passes when all selected
Workers completed tasks and the exact numerical results/counters reconcile.
No workload is submitted by the collector without the explicit flags.

For tests or reviewing recorded observations without a cluster, use the
`--offline-bundle` option with a JSON object containing `snapshot` (NodeList,
PodList, DaemonSet under keys `nodes`, `pods`, `plugin`), `visibility`
(worker ID -> raw CSV collected from fixed `nvidia-smi` query), and `summary`
(Hub admin summary). This path **always** returns
`OFFLINE_SUPPLIED_EVIDENCE_ONLY`, `qualified_workload=false`,
`live_gpu_validated=false`; it will not access the cluster or submit jobs.
Do not publish raw Pod specs, kubeconfig, tokens, user data or host UUIDs.

An identity change or unmatched count stops the test. The tool doesn't
assert privileged hardware attestation or that every comparison happened
atomically. A physical-node failover, in-flight failure, GPU performance
under vLLM, hardware-level tenant isolation, and legal FTO still require
separate validation. Do not describe this local suite as a physical GPU test.

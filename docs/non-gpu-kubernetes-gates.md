# Disposable hosted Kubernetes acceptance gates

The operator may temporarily copy `docs/private-non-gpu-kube-gates.example.yml` into
`.github/workflows/non-gpu-kube-gates.yml` in an explicitly approved **private**
repository and manually dispatch one of `pod`, `network` or `cnpg` on the exact
candidate commit. The `all` option runs those gates sequentially; each gate has
a 12/13/18-minute timeout, and the complete standard hosted runner job is
capped at 40 minutes. Inspect remaining runner quota first; these are upper
bounds, not estimates of actual consumption. The workflow does not trigger on
push, require repository secrets, upload artifacts, publish images, or use a
GPU/larger runner. It retains the existing source-verification workflow.

Run locally on a disposable Docker-capable VM only if authorized. For example:

```sh
# Pod smoke (CPU-only; actual Helm install and delayed registration)
docker build -f Dockerfile.pool --build-arg BASE_IMAGE=python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 -t gpu-fabric:ci .
kind create cluster --name gf-ci --image kindest/node:v1.34.3@sha256:08497ee19eace7b4b5348db5c6a1591d7752b164530a36f855cb0f2bdcbadd48
kind load docker-image gpu-fabric:ci --name gf-ci
bash ci_k8s_smoke.sh
kind delete cluster --name gf-ci

# Two logical nodes, actual Calico and PostgreSQL/TLS, never a real cluster:
RUNNER_TEMP="$(mktemp -d)" bash ci_network_policy.sh

# Three logical nodes, PostgreSQL-only image and CNPG:
docker build --platform linux/amd64 -f Dockerfile.pg-only --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 -t gpu-fabric:ha-ci .
kind create cluster --name gf-ha-ci --config ci_kind_ha.yaml --image kindest/node:v1.34.3@sha256:08497ee19eace7b4b5348db5c6a1591d7752b164530a36f855cb0f2bdcbadd48 --wait 180s
kind load docker-image gpu-fabric:ha-ci --name gf-ha-ci
bash ci_cnpg_ha.sh
kind delete cluster --name gf-ha-ci
```

The CNPG script verifies an immutable checksum of the official CNPG 1.28.4
manifest before installation. It retains three PostgreSQL replicas, required
synchronous durability, failover quorum and required anti-affinity; it does not
manually promote PostgreSQL. Before stopping a test worker-node container,
the Python gate requires explicit confirmation, the exact Kind node set,
Docker's Kind cluster and worker-role labels, and the current disposable
Kubernetes context. It records three acknowledged CPU jobs before fault, then
observes actual NodeReady loss, a different automatic primary, exactly one
ready rw EndpointSlice target, SQL confirmation the new primary is writable,
all previous job results and idempotency keys, and a newly completed job while
the original node remains stopped. On restart the old node must return Ready,
three database Pods must be Ready on distinct logical nodes, and SQL must show
one writable primary and two streaming synchronous-quorum standbys. Finally
it deletes the surviving Hub Pod, requires a new UID, and verifies all four
results through the new Hub. Runtime PG image IDs are recorded; this is not a
new software-supply-chain approval of the operator's default operand image.

The Calico lab requires Hub on the control-plane logical node and Workers,
database, approved and unapproved client probes and rogue server on the
separate logical worker node. It additionally places a denied same-namespace
probe on the Hub node. This ensures cross-node CNI traffic actually traverses
a logical node boundary and preserves original TLS, egress and projected Secret
rotation checks. Standard Kubernetes NetworkPolicies remain additive and do
not protect against privileged host access.

## Local validation and outstanding gate

The current offline validation environment had no Docker executable, Docker
socket, Kind, kubectl or writable cgroups. Actual hosted execution has not
been done here. Four offline guard/health-check unit tests passed, including
destructive-target ownership refusal, exact writable EndpointSlice identity,
replica separation and synchronous quorum, and rejection of a terminating Hub.
Bash syntax, Python compilation, and the workflow YAML parse passed. Those
checks are not equivalent to real Kubernetes acceptance; only a successful
operator-approved workflow execution and its actual receipt output may qualify
the new candidate.

Even a successful Kind run uses logical nodes sharing one VM and local
provisioned volumes. It is not independent physical hosts, racks, power or
storage failure domains; geographic disaster recovery, GPU runtime, physical
loss, production availability and RTO/RPO remain separate acceptance work.

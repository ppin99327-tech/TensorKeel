# Deployment and operating runbook

Start with the [offline CPU evaluation](first-run.md). That intentionally
uses a disposable SQLite database; it is not an installation method for
a production service.

## Choose the deployment boundary

| Scope | Prerequisites | Release status |
|---|---|---|
| Offline CPU lab | POSIX, Python 3.10+, writable temporary directory, loopback TCP | Development only; no external dependencies |
| Source regression | Python 3.10+, Node.js; locked optional dependencies for integration fixtures | See `docs/evidence/` and [qualification](non-gpu-release-qualification.md) |
| Private CPU PostgreSQL cluster | Linux/amd64, Docker/OCI builder, reviewed Python Alpine image, PostgreSQL DSN, credentials, TLS, Kubernetes API, Helm 3, CNI, 3 schedulable failure-separated nodes | CPU OCI candidate only, exact build and scans must pass |
| GPU pilot | Above plus exclusive supported whole NVIDIA device, appropriate drivers/runtime, GPU device plugin, pinned and scanned Worker image and matching inventory, CUDA/engine-specific prerequisites | Hardware and exact-artifact acceptance required; see [hardware gate](hardware-acceptance.md) |
| Enterprise HA | Dedicated independent failure domains, healthy PostgreSQL quorum and backups, external immutable result store, tested CNI, certificates, identity, monitoring, spare capacity and approved runtime/model licenses | Production qualification is independent of source availability |

Use the reviewed tool versions in [test-tool-versions.md](test-tool-versions.md).
Kubernetes manifest validation has historically used 1.34 and 1.36; this is
not a claim that every distribution or release is supported. PostgreSQL 17
and 18 have historical integration evidence. Always run the acceptance
checks on the exact target version. The HA generator requires three
distinct schedulable hostnames. Count available nodes and reserve recovery
capacity before proceeding.

The Debian/SQLite development image is **excluded from formal OCI release**:
its actual historical 0.42.1 scan found 2 Critical and 65 High matches. Do
not expose it as a network service. The PostgreSQL-only CPU runtime
removes SQLite support and requires an explicit external DSN. See
[release image scope](release-image-scope.md) and [PG-only build](pg-only-runtime.md).

## Build the reviewed CPU candidate

```sh
docker build --platform linux/amd64 -f Dockerfile.pg-only \
  --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 \
  --build-arg WITH_S3=1 -t gpu-fabric:pg-only .
```

A tag is for the isolated local build or disposable cluster only. For a
connected environment, publish **only to an approved private registry**
after the exact image passes the release gate; reference the approved
immutable digest, not a mutable tag. No public registry or cloud
deployment is authorized by these commands. Ensure the image is actually
available to all intended nodes before installation.

## Generate and review a private CPU deployment

Do not run this example against an existing application namespace.
Copy `cluster.example.json` and use only `backend: cpu` for this
procedure. Replace example inventory labels with deliberately selected
lab identifiers. CPU Worker node labels are inventory metadata, not
physical placement enforcement; GPU-only renderer rules add node selectors.
Inspect actual Pod placement before assigning failure-domain meaning.

```sh
export GF_CONTEXT='<reviewed-disposable-context>'
export GF_NAMESPACE='gf-pg-lab'
export GF_IMAGE='<reviewed-registry>/gpu-fabric@sha256:<reviewed-image-digest>'
export GF_CONFIG='/secure/path/cluster.cpu.reviewed.json'
kubectl --context "$GF_CONTEXT" get nodes -L kubernetes.io/hostname
kubectl --context "$GF_CONTEXT" create namespace "$GF_NAMESPACE"
```

Create two Secrets via an approved secret-management workflow. Example
commands below consume locally prepared, owner-readable-only files
(`chmod 600`); do not put credentials in shell history, source config,
Git, Helm values, or issue logs. The tokens file contains the actual
environment variable names specified by the reviewed configuration,
including admin, tenant and Worker tokens. Generate independent strong
random values. The DSN file contains the PostgreSQL DSN in key `dsn`;
require the database identity, TLS verification and appropriate scoped
role. It points to an initialized, reviewed private PostgreSQL primary.
Use the platform's existing credential injection/rotation policy.

```sh
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" create secret generic gf-tokens \
  --from-env-file=/secure/path/gf-tokens.env
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" create secret generic gf-pg \
  --from-file=dsn=/secure/path/gf-pg.dsn
python3 deploy/helm_values.py --config "$GF_CONFIG" --namespace "$GF_NAMESPACE" \
  --image "$GF_IMAGE" --secret gf-tokens --pg-secret gf-pg > gf-values.json
helm lint charts/gpu-fabric -f gf-values.json
helm template gpu-fabric charts/gpu-fabric -n "$GF_NAMESPACE" -f gf-values.json > gf-rendered.yaml
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" apply --dry-run=server \
  --validate=strict -f gf-rendered.yaml
```

The generated values contain complete explicit namespace-bound manifests,
not arbitrary scheduler overrides. Inspect the rendered workloads,
selectors, Secret references, NetworkPolicies and resource limits; do
not include Secret contents. This path creates three Hub replicas,
anti-affinity, readiness/liveness probes and a disruption budget. It
does not create PostgreSQL by itself. The optional CNPG generator
described in [database.md](database.md) is a separate reviewed
infrastructure operation. Require storage appropriate to PostgreSQL
and actual private result-backend tests; separate credentials and backup
retention from Hub release operations.

For TLS / commercial deployments use reviewed TLS settings in config,
separate CA-only Worker Secret, signed review and full-image SBOMs. The
Hub cert SAN must match `gf-hub.<namespace>.svc`; kubelet HTTPS probes
do not independently validate server identity. Verify NetworkPolicy
enforcement with the actual CNI; simply creating the objects is not
evidence. See [strict network](strict-network.md), [credentials](credentials.md)
and [ingress](ingress.md). Do not install template placeholders.

## Install and observe

Only once the rendered manifest and target context have been reviewed:

```sh
helm --kube-context "$GF_CONTEXT" install gpu-fabric charts/gpu-fabric \
  -n "$GF_NAMESPACE" -f gf-values.json --wait --timeout 5m
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" rollout status deployment/gf-hub --timeout=5m
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" get deploy,pods,svc,pdb,networkpolicy
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" port-forward svc/gf-hub 8090:8090
```

A port-forward defaults to loopback; keep it private. Use the configured
HTTP/HTTPS scheme and trusted certificate as appropriate; for verified
TLS, use the configured hostname and CA rather than disabling validation.
Check `/healthz` and `/readyz` with the expected credential policy,
then use the reviewed tenant token and supported CPU matrix job described
in the [API overview](api.md). Verify successful result, repeated
idempotency key, Worker visibility and actual PostgreSQL state continuity.
A healthy HTTP endpoint alone does not prove hardware, database or
storage fault tolerance.

## Upgrade and rollback

1. Capture the exact current chart, digest-pinned image/config, `helm
   history`, DB schema/policy identity, retained receipts and backup
   verification. Make sure all prior images remain available. Check
   [upgrade.md](upgrade.md) for the **SQLite-only historical** migration
   boundary. Do not apply that migration to PostgreSQL.
2. Prepare new reviewed config and values; repeat lint, template and
   strict server-side dry-run. Compare workload, credentials, database
   and policy changes. Establish migration and backward-compatibility
   requirements and a recovery plan before changing a live database.
3. Drain or suspend admissions when incompatible code/config is involved.
   Use [rolling shutdown](rolling-shutdown.md) and [worker rollout](worker-rollout.md);
   verify outstanding/uncertain leases rather than terminating them blindly.
4. Once reviewed, a compatible release can be applied:

```sh
helm --kube-context "$GF_CONTEXT" upgrade gpu-fabric charts/gpu-fabric \
  -n "$GF_NAMESPACE" -f gf-next-values.json --wait --timeout 5m
helm --kube-context "$GF_CONTEXT" history gpu-fabric -n "$GF_NAMESPACE"
```

5. Repeat readiness, a canary job/repeated receipt, Worker registrations,
   storage, tenant isolation and metrics checks. If the new release fails,
   stop new admissions and inspect active/uncertain work. A Helm rollback
   restores Kubernetes release objects only, not database state or
   external objects. Only use it if the prior application is compatible
   with the current durable ledger/config and reviewed rollback conditions
   are met:

```sh
helm --kube-context "$GF_CONTEXT" rollback gpu-fabric <reviewed-revision> \
  -n "$GF_NAMESPACE" --wait --timeout 5m
```

   Verify real receipts and database consistency after restoring the
   objects. Incompatible data/schema changes require a separately tested
   DBA recovery and fencing procedure. Avoid automatic atomic rollback
   when durable state compatibility is not established.

## Diagnostics and cleanup

```sh
helm --kube-context "$GF_CONTEXT" status gpu-fabric -n "$GF_NAMESPACE"
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" get pods -o wide
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" get events --sort-by=.lastTimestamp
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" logs deployment/gf-hub --tail=100
kubectl --context "$GF_CONTEXT" -n "$GF_NAMESPACE" get endpointslices,networkpolicies
```

| Symptom | First check |
|---|---|
| Pending Hub pods | Three schedulable hostnames, anti-affinity, resources |
| Worker Pending | Reviewed node selector/name, available resources, image pull permissions |
| Hub readiness fails | PostgreSQL DSN Secret reference, database primary/readiness, TLS trust, migration/policy compatibility |
| Worker fails register | Tenant/Worker scope, inventory physical identity, Hub endpoint/cert, version compatibility |
| Jobs remain queued | Worker health/profile/trust domain, capacity/session/lease health and quota |
| Network timeout | Service and EndpointSlice, actual CNI enforcement, explicit allowed DB/Worker egress |
| Results unavailable | External store identity, credentials, storage availability and integrity checks |

Redact bearer tokens, DSNs, customer payloads, private hostnames and
object paths before sharing diagnostics. See [monitoring](monitoring.md)
and [disaster recovery](disaster-recovery.md) for operational workflows.
Uninstall only the confirmed disposable release after draining work:
`helm --kube-context "$GF_CONTEXT" uninstall gpu-fabric -n "$GF_NAMESPACE"`.
External PostgreSQL, Secrets, persistent storage and independently managed
infrastructure are not Helm-owned; don't delete them by default.

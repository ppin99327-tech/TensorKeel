# One-step approved serving launch (initial NVIDIA whole-card replica)

The launcher joins the reviewed model artifact, local/shared model repository,
dedicated NVIDIA lifecycle template, private endpoint and durable request
admission ledger into one resumable operator workflow. It does not fetch a
remote model automatically, build an engine image, enable MIG/MPS, share CUDA
contexts across tenants, create GPU capacity, or claim actual engine/GPU
qualification. It starts exactly one reviewed dedicated replica; subsequent
capacity changes use the serving controller, not another launch.

## Operator prerequisites

- Complete the [model installation](model-install.md) review. The artifact ID,
  manifest SHA-256, review SHA-256, runtime profile/Tokenizer/context/KV
  estimates are bound to the reviewed deployment template.
- Prepare an operator-owned installed artifact root and optionally a reviewed
  shared repository root backing the exact pre-existing read-only model PVC.
  Use the [model distribution](model-distribution.md) qualification and ensure
  the Kubernetes init verifier can read exactly the final artifact bytes.
  The launcher does not mount or provision a PVC.
- Review the Kubernetes context, dedicated non-shared NVIDIA pool, workload
  namespace, immutable image digest and image review, static replica roster,
  per-replica Secret references, exact private TLS service origin and reserved
  private ClusterIP, token, and trust CA. Dedicated whole-card engines cannot
  share nodes with TensorKeel's existing static application Workers or another
  engine workload. Protect cluster labels, selectors, Service registration,
  additive NetworkPolicies, PVC data and Secrets from untrusted mutation.
- Configure the exact corresponding replica in the serving plane router and
  its managed admission gate, initially inactive. Bind the controller ID and
  deterministic replica identity digest. Use the same durable PostgreSQL
  primary/ledger as the live Gateway, not an independent SQLite database.
- Reserve a private operator-owned local directory (0700) for the persistent
  launch journal. Use one authoritative coordinator and journal per service
  for the initial launch. Do not run the service's autoscaling controller
  concurrently with its initial arrival. The shared durable apply/fence gate
  separately prevents simultaneous non-transactional writes by controllers.

## Configuration and CLI

A trusted local configuration document (write it on your admin machine, not
in a tenant request) has the following structure. The full validated
`template` and `serving_plane` objects are omitted here to avoid implying
that sample placeholders are reviewed production values.

```json
{
  "schema": "gf-serving-launch-config-v1",
  "journal_root": "/srv/gf-launch-journal",
  "artifact_source_root": "/srv/gf-model-store",
  "repository_root": "/srv/gf-shared-models",
  "template": {},
  "serving_plane": {},
  "tenant_ids": ["existing-tenant"],
  "pg_dsn_env": "GF_SERVING_POSTGRES_DSN",
  "allow_rollback": true
}
```

The repository root may be null when the installed artifact root itself is the
approved PVC backing store. The template must specify one initial active
replica, and the serving plane uses the existing router policy. CA and
credential references are local reviewed files/environment variables; no raw
secret values are written into the plan or journal.

Review the output of the read-only planning command before execution:

```sh
python3 serving_launch.py --config /srv/gf-admin/launch-config.json plan > reviewed-launch.json
```

Only after the administrator approves the exact `launch_sha256` and static
template/repository/endpoint review:

```sh
python3 serving_launch.py --config /srv/gf-admin/launch-config.json run \
  reviewed-launch.json --confirm-launch-sha256 APPROVED_DIGEST --execute \
  --wait-seconds 120
```

The command runs the full approved workflow and awaits a real readiness
witness within the bounded wait setting (up to 600 seconds). If still
starting, repeat the identical run command; an intent already begun is not
blindly repeated. `--wait-seconds 0` executes one state transition only.
`status` reads the local journal without applying cluster changes. Exit codes:
0 denotes active (or successful read-only plan/status), 3 a nonterminal
waiting/checkpoint, 2 a refused/failed/rolled-back/uncertain state.

The controller integration is via `LaunchWorkflow(...).advance(...)` or
`.run(...)`; these are blocking administrator/background operations, not
request/transaction-lock operations. Bind their roots, template and endpoint
from trusted operator configuration. Never allow tenant/user request JSON
to provide filesystem paths, URLs, arbitrary Kubernetes manifests or
credentials. The GUI may present the reviewed digest and progress of that
workflow, not invent an endpoint or display a model as serving before the
durable gate is active.

## State progression and failure semantics

1. Review and bind artifact, template, fixed replica, exact endpoint digest,
   controller identity and rollback authorization to one launch digest.
2. Verify/publish the approved immutable artifact to the configured
   repository. Reverify the destination before any execution.
3. Confirm the initial dedicated Kubernetes resources are absent and the
   gate is inactive/drained with zero live/ambiguous requests. Persist exact
   gate action/fence intent, deny admission, then confirm its receipt.
4. Persist the reviewed one-wave apply intent. The runtime adapter reserves
   a durable cross-controller apply hold before invoking server-side dry run
   and one Kubernetes apply; the hold stays closed on ambiguous outcome.
5. Confirm exact reviewed Deployment/Service/NetworkPolicy identity, live
   revision, ownership UIDs, ClusterIP pin, pod/ReplicaSet ownership and
   exact ready EndpointSlice target. Independently perform private TLS health
   and model-ID probes; a Kubernetes Ready flag alone is not an activation.
6. Recheck gate fence/revision and zero requests, persist activation intent,
   then use the durable serving gate callback. Only a confirmed matching
   action receipt/fence and active admission marks the launch active.

Fully completed phases and approved identities are persisted with CAS
revisions using exclusive locking, atomic write/rename and fsync. The
journal is owner-private and contains state/identity, not response content,
prompt data or raw tokens.

An ambiguous Kubernetes apply is not automatically retried and remains
fenced until the **runtime's** explicit verified reconciliation process.
An absent, stale, unrelated, partially applied or conflicting observation
is not success. A process crash before/after a ledger action is handled by
matching its durable receipt and fence; without evidence it remains
uncertain. Unknown or slow startup may simply remain waiting. The launch
never automatically opens an endpoint after timeout.

Automatic rollback is intentionally narrow: the **approved plan** must
authorize rollback, a confirmed apply must have captured the exact
Deployment/Service ownership UIDs, and a fresh current-generation
observation must positively identify startup failure with the same
ownership. Gate denial must be confirmed with zero live and ambiguous work,
and the durable runtime must acquire the apply hold again. Rollback scales
only that reviewed replica to zero, not deleting resources, model data or
other workloads. After exact stopped observation, the durable gate is
returned to inactive; inability to establish these facts is reported as
uncertain/failed rather than issuing destructive commands. Never remove
journal files to clear uncertainty.

## Qualification boundary

`python3 -m unittest discover -s tests -p test_serving_launch.py -v` exercises
real local fixture artifact verification/distribution and persistent journal,
read-only CLI plan/status, fake Kubernetes API observations (ownership,
service pin and endpoint target), successful launch, idempotent resume,
confirmed failure/rollback, uncertain apply/activation, changed UID/fence
and active/ambiguous request exclusions. No live Kubernetes mutation,
NVIDIA GPU, vLLM model inference, real cluster DNS/NetworkPolicy/physical
storage or production readiness is asserted. Those require reviewed
hardware/cluster/engine image/credentials and an independent acceptance run.

# Fault-domain serving evacuation, durable fencing and reviewed resume

This workflow is an executable logical evacuation path for the dedicated
serving plane: it removes affected replica endpoints from admission so new
traffic may use healthy unaffected replicas; existing in-flight requests
remain tracked in the authoritative durable ledger. It does not migrate
running GPU memory, replay unknown requests, stop/kill Kubernetes Pods,
simulate physical power failure, or mutate servers. Existing reviewed
Kubernetes lifecycle/recovery procedures repair or replace unavailable
engines separately. Non-GPU operational tests are not physical GPU or
independent geographic DR acceptance.

## Build a reviewed plan

Provide the existing validated dedicated model-service spec and an
operator-reviewed topology file with one row per enrolled replica.

    [
      {
        "replica": "r001",
        "node": "compute-node-01",
        "rack": "rack-a",
        "power_domain": "feed-a",
        "network_domain": "fabric-a",
        "site": "site-east"
      }
    ]

The optional gpu_uuid field may be included only when independently reviewed
actual physical assignment is known. It is not inferred from deployment or
node name. All failure labels must be explicitly reviewed; no missing
topology labels are guessed. The selector file is a JSON array, for example:

    [
      {"kind":"node","value":"compute-node-01"},
      {"kind":"network_domain","value":"fabric-a"}
    ]

Allowed scope kinds: node, rack, power_domain, network_domain, site, replica
and reviewed gpu_uuid. The union is computed without double-counting
overlaps; all enrolled replicas in affected domains are fenced, but only
replicas originally active in the reviewed spec are candidates for later
resume. Reuses enterprise_resilience to evaluate logical capacity; no
in-flight request is assumed restartable. Maintenance plans below the
reviewed ready-capacity floor are rejected; emergency incidents prioritize
denying affected admission even if availability becomes degraded.

    python resilience_runtime.py plan service-spec.json topology.json selectors.json --controller-id service-controller --mode incident > dr-plan.json
    python resilience_runtime.py init dr-journal.json dr-plan.json --operator incident-owner --confirm-plan-sha256 REVIEWED_PLAN_DIGEST
    python resilience_runtime.py status dr-journal.json

The journal is a private owner-only local POSIX file with atomic replace,
fsync, exclusive lock, revision CAS and monotonic fencing. Use a dedicated
operator controller and pause ordinary autoscaling and other launching
workflows for this service until recovery completes. Durable serving-gate
ownership/fence/revision excludes stale gate updates, but a single local
journal is not a distributed HA orchestrator. The plan digest binds exact
reviewed topology, original service version, selector union and capacity
floor. Do not accept tenant-supplied topology or fault labels.

## Actual operator runtime

Use the exact approved serving configuration and trusted Kubernetes context,
namespace, pool review and dedicated PostgreSQL DSN from a private environment
variable. Default tick performs read-only actual Kubernetes and managed
gate observations, without denying or reactivating endpoints:

    python resilience_runtime.py tick dr-journal.json --serving-config reviewed-serving.json --postgres-env GF_SERVING_PG_DSN --context approved-context --namespace dedicated-serving --pool-review-sha256 REVIEWED_POOL_DIGEST

To permit an actual reviewed gate action on that tick, append --execute and
--confirm-plan-sha256 REVIEWED_PLAN_DIGEST. A tick issues at most one durable
gate action; repeat under operator control. The runtime validates every
managed replica identity and private pinned endpoint against the original
reviewed service. It observes actual Kubernetes resources, independent
engine identity/private Service, actual router health and database readiness.
If Kubernetes read access fails, emergency durable deny may still proceed
using verified managed ledger identity; missing Kubernetes health cannot
authorize resume. If database/ledger is unavailable, no fence is falsely
reported as successful. Serving requests must still fail closed when their
authoritative admission ledger is unavailable.

For each affected endpoint, actual durable gate deny occurs with exact
controller/identity, expected revision and monotonic fence. It atomically
prevents new ledger request binding. Drain remains pending if any running
or uncertain receipt or external apply intent remains; existing requests
may complete naturally. No uncertain receipt is discarded or refunded.
An operator separately confirms upstream requests have stopped before
reconciling an uncertain receipt. New surviving-replica requests use normal
serving routing/quotas. A planned maintenance operation also checks current
healthy unaffected capacity before each deny.

## Review recovery and resume

Once all affected gates deny new admission and the durable active/uncertain
receipt counts are zero, the journal stays fenced. Repair servers, GPUs,
network paths, storage and model services with reviewed existing operational
procedures. Prepare an operator evidence record after verifying the exact
cleared fault scope plus real dependency recovery, including any applicable
authenticated PostgreSQL logical DR archive, fenced restore/promotion and
S3/POSIX object verification already provided by the separate DR tools.
This step does not itself run a database restore, verify physical fault
clearance or replace data. The evidence digest is the separately reviewed
dependency health record, not an inferred proof.

    {
      "observed_at": 1234567890.0,
      "plan_sha256": "REVIEWED_PLAN_DIGEST",
      "selectors": [
        {"kind":"network_domain","value":"fabric-a"},
        {"kind":"node","value":"compute-node-01"}
      ],
      "dependency_review_sha256": "REVIEWED_DEPENDENCY_RECORD_SHA256",
      "faults_cleared": true,
      "dependencies_verified": {
        "database": true,
        "storage": true,
        "network": true,
        "gpu": true,
        "model": true
      }
    }

Selectors must match the sorted reviewed plan exactly; digest strings and
timestamps must be actual. Evidence is accepted for at most 15 minutes.
Then, with explicit operator review and the current journal revision:

    python resilience_runtime.py arm-resume dr-journal.json clearance.json --operator incident-owner --confirm-plan-sha256 REVIEWED_PLAN_DIGEST --expected-revision CURRENT_REVISION

Subsequent authorized ticks independently re-observe exact approved
Kubernetes runtime identity, ready private Service and healthy TLS/model
endpoint, current database/router health, absent apply intent and zero
durable receipts before activating one originally active endpoint at a time.
Each gate acknowledgement must be confirmed from a fresh ledger observation
before the next endpoint can resume. A replica that was inactive before
the incident is never activated by this workflow. Expired recovery evidence
requires fresh explicit review, not automatic resume.

An issued gate intent is saved before external mutation. Crash/unknown/
rejected outcomes hold the journal; no automatic retry follows. To
reconcile an ambiguous deny or activation, ensure old processes are fenced,
obtain a fresh objective observation of the exact durable gate outcome
using read-only runtime, and explicitly reconcile:

    python resilience_runtime.py reconcile dr-journal.json actual-observation.json --operator incident-owner --confirm-plan-sha256 REVIEWED_PLAN_DIGEST --expected-revision CURRENT_REVISION

The command records only a verified existing gate outcome (correct state,
identity/fence, no apply intent); it does not perform another mutation.
If the actual outcome is still unresolved, remain held. Dependency or
external K8s snapshot unknowns are never treated as ready.

## Local evidence

Six tests passed with real disposable PostgreSQL 17.12 enabled, including
a real transaction-backed serving admission ledger test of two overlapping
logical failure domains across six simulated engine replicas (four fenced,
two unaffected), actual denial of new binding, surviving request settlement,
running/uncertain receipt drain, operator-confirmed unknown disposition,
dependency evidence refusal, individually checked reactivation and new work
after recovery. SQLite in-memory ledger fixture exercises the same chain;
additional tests cover journal crash after actual deny, no automatic replay,
fresh fence reconciliation, capacity guard, malformed/stale evidence,
dependency unavailability and actual CLI plan/init/status. PG evidence:
evidence/0.42-resilience-runtime-real-pg.log. Only local disposable database
and synthetic observations were used; no cloud quota, remote deployment,
customer data, physical GPU, NIC, server outage or site fault was exercised.

The journal records gate action IDs/fences/revisions, affected active/
inflight/uncertain counts and observed healthy survivor capacity with
timestamps. This is evidence of local logical serving recovery, not a
measured production SLA, hardware recovery, RTO/RPO or inter-site DR.

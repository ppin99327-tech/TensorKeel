# Durable dedicated serving autoscaling controller

The controller consumes the reviewed NVIDIA-only serving lifecycle and the
existing bounded autoscale recommendation policy. It is one active operator
controller per service, not a distributed Kubernetes operator or GPU
virtualization layer. The separate serving admission ledger is authoritative
for routing. No unreviewed GUI mutation, native GPU memory migration, MIG,
MPS, HAMi, or automatic tenant endpoint creation is implemented.

## Policy, state and observation

Use a lifecycle history created by serving_lifecycle.py init. The operator
policy includes the six bounded fields min_replicas, max_replicas, queue_high,
queue_low, consecutive, cooldown_s; optional last_scale_at sets the initial
cooldown. Existing automatic policy requires 1..128 approved replicas
(minimum 1, because a zero-engine pool has no observed engine queue).
Explicitly scaling to zero remains an operator lifecycle operation.
Automatic scale-up/down changes at most one replica; sustained high queue
or sustained idle low queue must be observed for 2..12 separate samples
at least 5 seconds apart, with freshness <=120 seconds and cooldown >=30
seconds. Observations must be <=30 seconds old when a side effect is issued.
Unhealthy/unverified active replicas or unexpected inactive Pod/admission
state stop new automatic waves; no fabricated health/queue signal.

StateStore(path) owns a private mode-0600 POSIX JSON store under an
operator-controlled directory. It uses O_NOFOLLOW, owner/mode checking,
flock, atomic replace and fsync; revision CAS is available to callers.
One pending wave and a monotonic fence are persisted. A bounded event history
records reasons, not prompts, responses or credential values. Only one side
effect may be issued per tick. Intent is saved before calling adapter(action);
an exception, unknown receipt, rejected action, process crash after intent,
or timeout holds the wave for explicit human reconciliation. No automatic
replay follows uncertainty. This is single-controller local state, not
distributed HA; protect and back up the journal and ensure an old controller
cannot continue. The durable serving ledger also uses controller identity,
CAS revision, fencing and apply intent to exclude conflicting gate actions
during external Kubernetes mutation.

Observation exact contract:

    {
      "source": "operator_actual",
      "observed_at": 1234567890.0,
      "generation": 1,
      "waiting": 12,
      "running": 0,
      "replicas": {
        "r001": {
          "approved": true,
          "identity_sha256": "<replica_identity(spec, id)>",
          "identity_verified": true,
          "healthy": true,
          "kubernetes_desired": 1,
          "kubernetes_ready": 1,
          "private_service": true,
          "admission": "active",
          "inflight": 0,
          "uncertain": 0,
          "gate_fence": 7,
          "gate_revision": 2,
          "controller_id": "service-controller"
        }
      }
    }

Every enrolled replica must occur, including inactive ones; admission may be
active, inactive, disabled or draining. Unknown or applying state must not
be reported as approved/healthy. Generation is the current committed
lifecycle generation, even while a scale wave is incomplete. Health/identity
and Service must be actual independently verified observations, not a
caller assertion in a public request. Queue metrics must be from the exact
reviewed service. Durable inflight counts include running/uncertain receipts;
uncertain must separately be zero. Approved replica identity is computed
from immutable reviewed runtime, model/image, origin, placement and credential
references, not secret values. Both controller ID and identity must match
the static approved serving ledger configuration. Fixture mode accepts only
explicit source=fixture and never authorizes live transport.

## Wave and adapter contract

Scale up: inactive/closed gate -> durable apply intent -> one reviewed
Kubernetes start -> observed Ready and private Service -> independent exact
TLS/model/engine identity and healthy -> durable activate -> fresh observation
of active gate and healthy Pod -> commit new generation.

Scale down: atomic durable deny of new admission -> fresh observation of
closed/draining gate and zero durable inflight AND uncertain receipts ->
durable apply intent -> one reviewed stop -> verify desired=ready=0 ->
durable stop gate -> observe inactive and no receipts -> commit generation.
Other previously active replicas must remain healthy through the wave.
Automatic routing activation cannot precede independent confirmation.
The controller will not automatically restore an ambiguous partially
applied wave, since that could duplicate lifecycle mutations or activate
an unverified engine.

Action dictionary carries action_id, wave_id, monotonic fence, verb
(apply/deny/activate/stop), phase, replica, identity_sha256, plan_sha256,
reviewed plan, generation, expected_gate_fence, expected_revision,
controller_id, observed_at, source, evidence, drain_receipt. The adapter
must verify the reviewed plan and return exact action_id/fence, outcome
(confirmed/rejected/uncertain) and bounded receipt. Durable gate receipt
must match replica, controller, identity, revision+1, fence and expected
state. Never return confirmed on a dry-run or failed/unknown external change.
The root runtime adapter provides actual observation/gate callbacks. The
generic LifecycleApplyAdapter is opt-in and refuses external apply unless
transactional begin_apply and finish_apply callbacks establish the durable
apply intent; a failure leaves it closed for explicit reconciliation.
The fixture adapter cannot call a real cluster.

Python use:

    state = new_controller(lifecycle_state, policy, controller_id="service-controller")
    store = StateStore("/approved/private/controller.json")
    store.initialize(state)
    result = store.tick(fresh_observation, reviewed_runtime_adapter,
                        expected_revision=store.read()["revision"])

This function executes at most one bounded action when the adapter is
explicitly reviewed/enabled. A live adapter is never enabled by the GUI.
Root's separate operator runtime is responsible for approved Kubernetes
context/namespace, actual inventory, gate credentials, protected DB, TLS
identity, and true queue/health data.

## Local CLI and manual rollback/reconciliation

    python serving_controller.py init controller.json lifecycle.json policy.json --controller-id service-controller --fixture
    python serving_controller.py status controller.json
    python serving_controller.py fixture-tick controller.json fixture-observation.json --now 1000

The fixture tick is explicitly local and refuses an operator controller.
Observation timestamps in a fixture must correspond to its supplied clock.
For a held wave, first independently verify and fence all outstanding
processes and Kubernetes operations (including any partially applied action)
and resolve the durable ledger apply intent/uncertain request records via
the reviewed operator procedure. If actual stable deployment/router state
matches the original configuration or the pending desired configuration,
the operator may explicitly reconcile:

    python serving_controller.py reconcile controller.json actual-observation.json previous --expected-revision REVISION --confirm

Use choice desired only if the pending desired state is fully observed.
The reconcile command itself makes no cluster changes and does not remove
a ledger fence; it only records the observed stable outcome, advances
cooldown and clears local hold. If neither state matches, perform a reviewed
one-wave manual rollback from serving_lifecycle, after draining, observing
health and authorizing the router independently. Never substitute a forged
observation or resume an external action whose outcome is unknown.

## Validation scope

Eight local integration/regression tests passed: scale up with strict
private Service/identity/health, scale down with uncertain and active
receipts blocking until durable stop, actual local transactional ServingLedger
gate with simulated Kubernetes begin/finish apply intent and fenced stop,
crash after persisted intent, rejected/ambiguous result without replay,
manual reconcile, stale/duplicate/wrong-provenance/incorrect-identity/CAS
refusal, disabled live adapter, and actual local CLI fixture flow.

No real Kubernetes cluster, NVIDIA hardware, vLLM/SGLang runtime or GPU
inference, production PostgreSQL HA or remote infrastructure was deployed
by this module. Actual live staging verification and recovery drills remain
separate acceptance work.

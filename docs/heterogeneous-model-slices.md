# Heterogeneous model software slices (0.38 experimental)

One physical GPU stays under one trusted parent Worker, requesting exactly
one physical NVIDIA device. Each tenant binds exactly one reviewed model
profile and slice. Independent vLLM process groups can use different reviewed
models, model manifest, tokenizer tree, context ceiling, KV bytes/token,
fixed KV cache and workspace estimates simultaneously on the same physical
card; actual device operation has not been validated. No hardware
partition, MIG/MPS, HAMi, arbitrary CUDA container, CUDA interception,
transparent swapping, cross-tenant cache or GPU tensor transfer. Commercial
mode refuses this experimental route.

## Contract and scheduling

See [illustrative heterogeneous layout](../deploy/software-slices.heterogeneous-layout.example.json).
Manifest hashes are explicit placeholders, capacity and model estimates are
not actual measurements. Review exact model/tokenizer tree and actual GPU
capacity first. A new layout includes a models object keyed by reviewed
profile aliases and a profile field for each slice. Existing single-model
layout and lease digest/envelope are unchanged. Every contract must be used
and every owner unique; all memory budgets plus reserve fit reviewed
capacity. The parent Worker primary profile must be one of the configured
aliases, but eligible jobs explicitly match the tenant's assigned model.
Each tenant still has one permitted application profile. Clients cannot
choose another slice, model path or submit raw CUDA programs.

Hub verifies estimator model manifests and tokenizer subpaths per profile;
checks owner/model/units/KV before scheduling. Mixed-profile batches carry
model_profile in each lease job. Parent executor rechecks layout digest,
profile ownership, actual profile tokenizer and aggregate budgets before
dispatch. A bounded per-slice candidate window prevents a flood from one
model hiding the other; per-parent durable rotation preserves opportunities
if global batch size is 1. Per-profile wait notifications, virtual scheduling
and receipts are maintained; mixed-profile batch is excluded from
shape-specific runtime estimates. All Hubs require the same coordinated
policy. No DB schema changes, but layout model/ownership changes change the
policy hash. No automatic live-migration of an existing production ledger.
Continue to avoid unsupported streaming for model software slices.

## Independent lifecycle and resource adjustment

Separate reviewed model root, manifest and tokenizer; distinct owner process
group; private Unix endpoint (production path), lazy readiness, recovery,
idle reclaim of independently owned engines and blocked cleanup if old
process group is not confirmed stopped. Actual CUDA process memory and
compute isolation are not established. Per-profile tokenization and config
binding are independent; fixed reservations cannot be shared or borrowed
between tenants, including after idle reclaim. Hub can skip a blocked slice
while eligible healthy slices continue. Normal card-level hardware faults
can affect every slice.

For a **proposed** size/model/owner rebalance, run read-only
`python3 slice_reallocation_plan.py --plan reviewed-plan.json`.
Its JSON inputs are old_layout, new_layout, worker, snapshot (object of
observed_at Unix timestamp and admin summary), proposed_tenants (explicit
new tenant software_slice_only/profile/fair-policy contract). The planner
checks exact current parent digest, layout budgets and side-by-side
reservation/model changes. Refuses a stale snapshot, incompatible owner, or
physical capacity change; reports blockers when the old parent isn't
drained/offline, a queue isn't empty or any Worker is busy/quarantined.
It produces a review digest only, **never changes live policy**. Must
independently stop/verify old engine ranks and CUDA contexts, reconcile every
lease and result, backup ledger/store and obtain reviewed coordinated
policy-hash migration. The existing unchanged-policy SQLite upgrade tool
cannot be used to change active layout hashes. No live resize or automatic
borrowing in this version.

## Deployment and validation

Gateway validates all aliases in inference_profiles against each layout model
contract. Static Helm values render one physical GPU resource, no-sharing and
non-MIG selectors, TLS, per-parent immutable layout plus local profile config,
and only required read-only model volumes, with matching manifest path.
GPU Worker image entrypoint uses approved absolute --slice-layout and
--model-profile-config (profile alias -> model, manifest, tokenizer) paths.
These modes reject legacy single-model argument mixing; no new secret is
added to a ConfigMap. Actual image construction/scan/UDS/GPU/Kubernetes not
validated; test engine fixtures use private local TCP loopback because
AF_UNIX creation is denied in local sandbox. There is no production TCP
fallback. Test evidence:

    python3 -m unittest discover -s tests -p 'test_hetero*.py' -v
    python3 -m unittest discover -s tests -p test_slice_reallocation_plan.py -v
    python3 -m unittest discover -s tests -p test_model_slice_acceptance.py -v

See [operator actual GPU qualification](model-slice-acceptance.md), which is
read-only by default and opt-in only for isolated live tenant jobs. It
supports plan qualification for 2/4 slices on 1–128 physical parents and
requires independent fresh host GPU inventory. Fixture cardinality does
not demonstrate real GPUs. No eligible private free multi-card environment
was identified; the current host has no qualified GPU observation. No
remaining GPU.ai credit consumed. Measure per-slice actual GPU context and
VRAM, whole-card scheduler contention, model startup/reclaim, actual vLLM
Goodput/P95, OOM/worker fault handling and physical node failure in a
reviewed environment before production. Do not claim patent FTO, actual
hard isolation or 128 physical GPU capacity from the local tests.

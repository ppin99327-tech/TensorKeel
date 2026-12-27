# Reviewed workload-aware serving router (opt-in, preview)

This independent application-layer policy complements the existing pull-based
vLLM scheduler (see [dynamic-vllm-scheduling.md](dynamic-vllm-scheduling.md)).
It affects the dedicated reviewed HTTP engine path used by the ServingPlane,
not arbitrary CUDA applications, GPU slicing, hardware memory allocation or
KV tensor transfers. The default count/queue routing path is unchanged.

## Operator configuration

Within the existing serving configuration's `router.replicas.<id>` add a
`workload` object, and configure exact reviewed queue gauge names. Example
numbers and metric names below are illustrative, not validated hardware or
vLLM version settings:

```json
{
  "engine": "vllm",
  "endpoint": "https://vllm-a.example.invalid",
  "connect_ip": "10.10.1.20",
  "ca_file": "/operator/engine-ca.pem",
  "token_env": "ENGINE_TOKEN_A",
  "model": "approved-model",
  "upstream_model": "reviewed-weights",
  "capabilities": ["completion", "chat"],
  "max_context": 4096,
  "max_inflight": 4,
  "queue_metrics": {"running":"reviewed_running","waiting":"reviewed_waiting"},
  "workload": {
    "kv_metric":"reviewed_kv_fraction",
    "kv_limit":0.85,
    "capacity_units":16000,
    "units_per_second":1000,
    "fault_domain":"rack-a"
  }
}
```

All replicas of an enabled public model alias must opt in; routing cannot
silently fall back to an unguarded replica. Currently restricted to reviewed
dedicated vLLM **text generation** (no vision, embedding, rerank, or other
engine). Configure a separate alias for other capabilities. The exact metric
gauge names must be validated against the deployed engine version, exporting
one finite sample each per replica; absent, malformed, duplicate, out-of-range
or stale samples make the replica unavailable. Existing trusted private
endpoint, model identity, capabilities, tenant assignment, managed state,
health TTL and token governance remain in force.

Units are the existing conservative byte-based context proxy: UTF-8 prompt
bytes, chat envelope overhead and requested maximum output tokens. They are
not tokenizer counts, GPU bytes or billed tokens. Configure capacity/rate
in the *same* measured proxy units for the reviewed workload and runtime;
do not substitute total GPU VRAM. For each locally eligible request, held
local work plus the new estimate must fit
`floor(capacity_units * max(0, kv_limit - observed_kv_fraction))`.
This can double-count work already represented by engine gauges and
intentionally errs on the side of shedding. This does not guarantee
allocator-level safety, especially with stale samples or other clients.

The score uses held local work, nominal context per observed waiting
request, and observed KV occupancy divided by the reviewed service rate.
If a tenant target is configured in `router.tenant_sla_seconds`, e.g.
`{"priority":2,"standard":5}`, prefer predicted target attainment, then
predicted latency buckets (100ms, or 5% of target bounded at 100–250ms).
Within a bucket prefer a less locally occupied approved fault domain, then
predicted latency, existing scoped affinity, and stable ties. No scheduling
queue, priority preemption, automatic migration or actual SLA guarantee is
introduced. A target may still be missed; report observed latency and all
admission failures. Tenant targets are operator settings, never user-supplied.
The domain preference spreads concurrent requests, not replicas or
availability zones. Failed dispatch is never retried on a second replica;
the existing durable receipt and uncertain budget semantics still apply.

Headroom/workload and domain accounting are local to a single router process.
The global ServingPlane ledger continues to enforce durable count and token
quotas, not global KV reservations. Do not advertise this as cluster-wide
strict cache admission. Real multi-Hub cross-process scheduling needs shared
reservation/telemetry design and additional tests; until then use this as
an advisory preview with conservative operator capacity limits. A declared
fault domain is not hardware or failure-domain attestation. Status exposes
aggregate local workload, configured capacity, observed KV and domain only;
no tenant prompts or secrets.

## Repeatable CPU experiment

```sh
python3 benchmark_workload_routing.py
python3 -m unittest discover -s tests -p test_workload_routing.py -v
python3 -m unittest discover -s tests -p test_serving_engines.py -v
```

The comparison calls the real production router reservation path in a
deterministic discrete-time CPU simulation. The baseline uses fixed
count/queue ranking but the identical conservative memory/eligibility guard.
Five predeclared scenarios × three request counts (32, 96, 192), including
overload, rack failure, and abrupt unobserved slowdown. No request retries.
Every offer is counted as a completed, rejected or uncertain outcome; misses
are not treated as successful. Service duration is a scenario assumption,
not measured inference. The separate real loopback HTTP tests use synthetic
responses and metrics, not actual vLLM.

Selected descriptive 96-offer results (all 15 pairs emitted):

| Scenario | Completed fixed→new | Synthetic target-good requests/tick | Standard completion P95 ticks | Uncertain fixed→new |
|---|---:|---:|---:|---:|
| Heterogeneous | 96→96 | 2.35→2.91 | 6→2 | 0→0 |
| Uniform | 96→96 | 1.96→1.96 | 2→2 | 0→0 |
| Saturated | 59→63 | 5.90→6.30 | 4→3 | 0→0 |
| Rack failure | 68→69 | 2.62→2.65 | 3→3 | 4→3 |
| Unexpected slowdown | 88→90 | 1.39→1.40 | 18→14 | 0→0 |

At 32 offers in the unexpected slowdown scenario, priority P95 worsens
2→6 ticks and goodput falls 1.07→1.00. At 192, completions rise 166→178
while goodput falls 1.60→1.38. Retain these adverse outcomes: a stale
reviewed rate can select a formerly fast replica. In all pairs, simulated
headroom violations were zero; this is an estimator property, not
measured GPU OOM avoidance. A CPU fixture is neither model throughput
nor proof of physical rack resilience, cost savings or commercial FTO.
Actual GPU calibration, engine-version support and fault-domain testing
remain necessary; the previous experimental tail-drain default is unchanged.

### Extended paired evidence: offered-SLO and occupancy proxies

The benchmark also reports target-good/all-offered, including rejections and
uncertain requests in the denominator, separately per tenant. Modeled busy
replica fraction integrates the time intervals with any active request per
available replica; modeled active-slot fraction instead integrates active
requests per available configured concurrency slot. Failed replicas are
excluded from the available denominator. Neither is GPU utilization. Lower
occupancy can just mean a faster modeled path or fewer successful requests;
higher occupancy is not automatically an improvement.

At 96 offers, the same paired experiment gives:

| Scenario | All-offer target-good fixed→new | Busy replica fraction fixed→new | Fault-to-new-offer completion (ticks) |
|---|---:|---:|---:|
| Heterogeneous | 90.6%→100% | 91.0%→65.7% | n/a |
| Uniform | 100%→100% | 87.1%→87.1% | n/a |
| Saturated | 61.5%→65.6% | 90.0%→93.3% | n/a |
| Rack failure | 70.8%→71.9% | 100%→100% | 1→1 |
| Unexpected slowdown | 70.8%→62.5% | 87.1%→84.5% | n/a |

All results are **modeled**. Recovery proxy is ticks from the scheduled fault
to the first completion of a post-fault offer; null means no such completion
was measured (including 32 offers in the rack scenario because offers ended
before the fault). It is not hardware recovery time or a restored failed domain.
The policy reclaims no physical cards. Unexpected slowdown all-offer SLO
also falls 90.6%→78.1% at 32 offers and 64.1%→56.8% at 192:
the new route's tradeoff is not hidden by completion-only latency.

Dispatch counts record reservations accepted by the model; retries are zero by
experiment design, not proof of exactly-once upstream execution. A charge ledger
is not executed in this benchmark. Actual cost and GPU utilization are explicitly
null; separate durable serving-ledger and fault tests must establish retry and
double-charge handling. The benchmark does not measure electricity or dollars,
hardware capacity/throughput or competing projects. To claim real improvement
run both policies on the same physical GPU, exact model/runtime, request traces,
concurrency and fault procedure, with synchronized independent telemetry, I/O
and power/cost basis, repeat the run, report rejection/uncertain/billed outcomes,
P95 and offered-SLO, and retain all regressions.

### Dispatch-time revalidation

The opt-in reviewed workload router now rejects explicit timestamps on
recognized queue/KV gauges. Immediately before the application POST, it
checks that the latest local observation is healthy and within the configured
TTL and the total locally reserved work still fits the observed headroom.
Freshly observed full running/waiting limits also prevent dispatch.
This closes a gap when durable binding, a delayed consumer or connection
setup takes time. No fallback POST or automatic retry is made; the non-stream
ServingPlane rejects the known pre-dispatch receipt, releases its unit
reservation and does not charge tokens. Incomplete streams remain
conservatively uncertain under the existing ledger semantics.

Actual private loopback fixture tests verify high KV and expired observation
after reserve result in zero engine POSTs, and normal recovery makes one POST.
A separate non-stream durable SQLite ledger test changes KV after bind:
the rejected receipt is charged zero, the subsequent successful fixture is
charged its reported three tokens once, and duplicate idempotency key dispatch
is blocked. This verifies a control-plane path, not real GPU or model
performance, PostgreSQL failover, or exactly-once external execution.

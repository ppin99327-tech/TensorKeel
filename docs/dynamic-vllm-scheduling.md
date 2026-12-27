# Model-aware vLLM scheduling (opt-in)
 
The scheduler keeps workers bound to one configured inference profile/model and trusted application process. It never allocates or moves KV tensors, intercepts CUDA, performs transparent memory swapping, or creates hardware GPU slices. A lease still owns the entire worker and its physical GPU. Existing default policies remain unchanged, including their durable policy hashes.

## Configuration

In the existing tenant policy:
* `weight` expresses relative priority (weighted virtual finish ordering, not preemption or strict priority).
* `max_pending_units` caps the **sum** of estimated units across queued and running jobs. Zero disables this optional limit. The existing count, estimated bytes and daily quotas still apply.
* `max_running_units` caps estimated units in active leases across all workers. Zero disables this optional limit. Unrunnable single submissions are rejected, and idempotent repeats do not consume additional budget. For vLLM one unit is approximately 64 reserved prompt plus maximum output tokens; other profiles use their own normalized units. These are request admission units, not exact billed tokens or equivalent compute across different models.

In each relevant vLLM worker policy:
* `kv_capacity_bytes` enables dynamic KV-aware admission. Zero disables it. Set it to a conservatively measured usable KV pool in bytes for the configured engine, not GPU total VRAM. A positive `max_kv_utilization` is required. Example (illustrative, not a hardware profile): `"kv_capacity_bytes": 4294967296, "max_kv_utilization": 0.75, "batch_bytes": 2147483648`.
* Existing `batch_bytes` remains a separate static cap; dynamic headroom is `floor(kv_capacity_bytes * (max_kv_utilization - observed_fraction))`. Every selected job reserves its tokenizer-derived estimated KV bytes (including the estimator's fixed overhead).
* A current, session-matched GPU/KV report remains a prerequisite; stale, malformed, absent and threshold-exceeding reports block dispatch. A high-pressure worker may defer for at most two seconds after submission if an eligible worker with the same profile, trust domain, and engine revision has materially lower queue pressure or KV occupancy and can accommodate the entire eligible candidate set in one bounded lease. If the candidate set exceeds the peer’s estimated headroom or request limit, the high-pressure worker proceeds with safe work rather than staying idle. It also proceeds when larger eligible requests, which only the other peer can fit, are waiting. More than 16 candidates short-circuit routing without a cluster-wide snapshot; telemetry acquired for admission is reused when recording a homogeneous performance sample. Near a soft completion deadline, it does not defer. Missing queue telemetry is not represented as a fabricated zero when comparing workers.
* Mixed-length non-economic requests can share one application lease, subject to aggregate headroom, tenant/org limits and at most 16 concurrent requests (the trusted engine adapter's concurrency cap). Actual execution remains vLLM's responsibility. Calibrated cost/SLA mode retains single-job leases; heterogeneous batches do not contribute shape-specific performance samples.

The coordinated policy-hash fencing rule still applies when enabling/changing these settings. Roll out the same configuration across replicas; do not bypass the policy fence. Model/tokenizer identity and the worker's engine revision must be validated by the operator's model deployment approval. The commercial KV feature-review gate is still mandatory in commercial mode.

## Local acceptance

```sh
python -m unittest discover -s tests -p 'test_dynamic_scheduling.py' -v
```

The tests use deterministic clocks and simulated GPU/engine metrics and a real authenticated local HTTP gateway with an in-process completion fixture; no GPU, downloaded weights or real vLLM performance are assumed. The flood case has 600 queued unit-ineligible requests from a high-weight tenant and verifies that they cannot hide an eligible small-tenant request behind the bounded candidate window. Other tests cover weighted ordering, quotas, idempotency, mixed lengths, cross-model/domain isolation, two-second fallback and missing/insufficient KV telemetry.

The estimator is an upper reservation proxy, not CUDA allocator enforcement. Occupancy samples are delayed telemetry, not a promise of free cache, and a single model's reported occupancy may be conservative when retained prefix-cache blocks are evictable. Benchmark and calibrate with real models, GPU hardware, varying sequence lengths and engine versions before accepting production latency or throughput claims. No automatic prefix-cache affinity or external cache sharing is attempted.

## Repeatable local comparison

Run `python3 benchmark_vllm_policy.py --jobs 96` (or select a specific
`--scenario mixed|low_pressure|skewed|saturated`). The benchmark compares
legacy unguarded capacity, the previous 0.34 first-job pressure-deferral rule
and the current capacity-aware work-conserving rule in an otherwise common
local fixture. Synthetic service ticks and token requests are prescribed;
job/lease IDs are deterministic for repeatable ordering. Python timings are
actual local claim latency, **not** model inference or driver timings.

| Scenario | Accepted, current | Old guarded elapsed ticks | Current elapsed ticks | Old→current P95 priority / standard | Current projected over-budget batches |
|---|---:|---:|---:|---|---:|
| Mixed lengths, uneven engine service times | 96 | 17 | 15 | 12/12 → 12/15 | 0 |
| Low cache pressure, equal service time | 96 | 7 | 7 | 6/7 → 6/7 | 0 |
| Skewed short/long burst | 96 | 26 | 26 | 11/16 → 11/16 | 0 |
| Saturated with tenant admission quotas | 55 | 25 | 24 | 14/20 → 14/20 | 0 |

All accepted requests completed, and neither guarded policy exceeded projected
cache or tenant unit limits in these scenarios. The saturated workload offered
96 requests; 41 were rejected by configured quotas, transparently counted rather
than treated as completions. Legacy dispatched 10, 8, 20, and 11 estimated
over-headroom batches respectively; these are capacity-proxy violations, **not**
observed GPU OOMs. Legacy completion times can be lower precisely because it does
not enforce the same estimated budget. The mixed workload's standard-tenant
tail worsened even though overall elapsed ticks improved: this is a throughput/
tail-latency tradeoff, not a universal improvement or a hardware speed claim.
The benchmark emits per-tenant queue and completion percentiles, admitted and
rejected request counts, estimated unit work and throughput, peak outstanding/
running units, quota violation counts, and actual local claim latency P95.

The two-second fallback, trust-domain and model identity constraints, weighted
virtual finish ordering, idempotency and hard configured tenant quotas remain
unchanged. No schema or persistent policy change is necessary. There is still
no real GPU evidence for TTFT, token throughput, OOM behavior or end-to-end
latency. A hardware-backed isolated pilot using a fixed approved vLLM model,
driver/runtime version and load generator is needed for those conclusions.

## 0.35.1 optional measured tail drain (development only)

Set `tail_drain: true` **on a vLLM Worker** with explicit
`kv_capacity_bytes` in a disposable development environment. Default
`false` is omitted from the policy hash, so the existing 0.35 policy remains
unchanged when disabled. Enabling changes the coordinated policy hash; do not
enable independently on live Hub replicas. Commercial mode refuses this
experimental switch. No database schema changes.

The initial mixed workload had high-pressure slow Workers accepting the last
few jobs just as the lower-pressure Worker could drain them faster. The
experimental rule uses measured durable lease completion intervals (not
claimed GPU execution time) from 2–3 wholly successful batches in the exact
current Worker session during the last 60 seconds. It only considers a small
quiet queue (at most 24 candidates, all at least 2 seconds old, fair policy),
a compatible ready and strictly less memory-pressured peer with fresh queue
telemetry, and a conservative projected fit in at most three sequential peer
batches. Both current running quotas and peer KV headroom must be respected;
the queue view includes larger requests that may be ineligible on the
original Worker. The projected completion time uses the peer's maximum recent
lease interval and original Worker's minimum, with 0.25-second margin.
Predicted deadlines must have sufficient slack. This is an estimate, not
a scheduling SLA or hard memory partition.

Extra deferral is bounded to 3 seconds from the original Worker's own latest
successful completion. Heartbeats, polling and fresh peer completions cannot
renew that anchor; if the peer goes idle, telemetry fails, or recent measured
speed is worse, the policy falls back. Existing admission / batch capacity
checks, weighted ordering, idempotency, and fencing are unchanged. No job
is moved after a lease is assigned; no CUDA interception, MPS/MIG,
KV tensor sharing or transparent VRAM management.

Run the paired local experiment:

```sh
python3 benchmark_vllm_policy.py --tail-matrix
```

Eight stable scenarios × three offered request counts (32, 96, 192): 24
paired comparisons. All accepted requests finish; admission counts match,
estimated KV over-budget batches and quota violations are zero. Four
pairs reduce total scenario ticks; no stable pair worsens completion P95
or total ticks. Mixed 96: ordinary P95 15→12, priority P95 stays 12,
elapsed 15→13; only the guarded rule measured in the synthetic clock.
No real GPU or inference execution.

The matrix also includes three adversarial nonstationary scenarios where
the low-pressure engine abruptly slows without prior telemetry indicating
the change. At switch tick 10 (late service 8), elapsed 26→26; switch
tick 11 (late service 12), elapsed 23→23 but priority P95 15→23; switch
tick 12 (late service 12), elapsed 15→24 even while ordinary P95 15→12.
All accepted jobs still complete, and estimated over-budget batches /
quota violations remain zero. The non-preemptible lease can outlive the
deferral window when a previously fast peer slows. **Keep this switch off
by default and in production until controlled real GPU calibration**.
Do not promote selected favorable fixtures into a general throughput claim.

The synthetic comparison also records offered-request attainment of an
illustrative 12-tick completion target per tenant and confirmed good requests
per tick. These numbers are not a real SLA; rejected/unfinished jobs are not
counted as compliant. The live client requires operator-selected thresholds.

### Related open-source approaches and engineering decisions

Independent design review (public maintainer documentation; no external
implementation imported or reproduced):

| Project, source | Principle | TensorKeel decision |
|---|---|---|
| [vLLM tuning](https://docs.vllm.ai/en/stable/configuration/optimization/) | Engine separates prefill/decode work and balances token budget/latency. | Use supported engine interfaces and measure TTFT, completion latency and per-tenant goodput; do not implement CUDA or engine-level slicing. |
| [llm-d optimized baseline](https://github.com/llm-d/llm-d/blob/main/guides/optimized-baseline/README.md) and [autoscaling](https://github.com/llm-d/llm-d/blob/main/docs/architecture/autoscaling/README.md) | Inference demand and token pressure can be more informative than raw GPU utilization. | Prioritize trustworthy queue/token pressure and recent observations, fail closed on absent/stale signals. Only aggregate current engine telemetry is used; future token backlog needs actual engine support and validation. No prefix-cache transfer or cross-tenant cache sharing. |
| [Ray Serve backpressure](https://docs.ray.io/en/latest/serve/production-guide/best-practices.html) and [routing policy](https://docs.ray.io/en/latest/serve/llm/architecture/routing-policies.html) | Limit admission/queueing; separate deliberate shedding from faults and avoid blindly routing to busy replicas. | Retain strict tenant/organization admission and separate outcome counts from successful-latency metrics. The next validation should measure shed rate and goodput at the same offered load. |
| [Kueue fair admission](https://kueue.sigs.k8s.io/docs/concepts/admission_fair_sharing/) | Evaluate fairness over resource consumption, not just request count. | Continue comparing estimated units per tenant and explicit quota; no Pod preemption or automatic borrowing is introduced in the request scheduler. |

Open documentation provides useful benchmarking/design principles, not blanket
patent clearance. Do not translate their code into this project, import
protected techniques or claim commercial FTO.

### Strict observation ingestion and 1.0 acceptance boundary

A fresh direct scrape is not proof that an exported sensor value is current.
Recognized malformed, non-finite, out-of-range, fractional queue/counter or
explicitly timestamped samples invalidate the entire Worker KV report; an
unknown or corrupt rank must not silently reduce the maximum. Both recognized
occupancy aliases contribute to the conservative maximum when present.
Unrelated metric families and HELP/TYPE comments are ignored. This policy
requires trusted, untimestamped direct engine metrics, not replayed exporter
samples. Even a direct scrape cannot establish hardware attestation or actual
allocator-level availability.

The local HTTP acceptance now drives actual /metrics -> VLLMBackend ->
authenticated Worker heartbeat -> Hub claim -> fixture completion: seven
different invalid observations and an elevated legacy alias block new
admission, then a valid observation resumes exactly one dispatched fixture.
No actual GPU or vLLM model is executed. On dedicated HTTP workload routing,
a fresh local guard is checked again before writing application request bytes;
a stale or newly over-budget reservation is rejected pre-dispatch. It is still
a per-router-process estimate, not a globally shared KV reservation.

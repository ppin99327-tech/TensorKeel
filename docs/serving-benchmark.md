# Repeatable serving benchmark

Use `benchmark_serving.py` for OpenAI-compatible **completion SSE** through
the reviewed serving gateway. This is separate from the existing job polling
benchmark `benchmark_live.py`. Both measure actual client observations, not
hardware certification. This client does not rent, discover, provision or
modify GPUs, automatically submit to external services, fetch models, or
retry uncertain requests.

## CPU fixture

Run the actual local gateway, ServingPlane and an HTTP upstream that returns
deterministic **synthetic** text and usage:

```sh
python3 benchmark_serving.py fixture --scenario 1 > fixture-1.json
python3 benchmark_serving.py fixture --scenario 2 > fixture-2.json
python3 benchmark_serving.py fixture --scenario 8 > fixture-8.json
python3 benchmark_serving.py fixture --scenario 128 > fixture-128.json
```

Scenario label is not GPU count or a simulated engine performance claim.
The fixture uses one local CPU HTTP mock and real production gateway admission,
receipt and SSE formatting. It sends synthetic events with a 5 ms fixture
delay; results measure this specific local test, not model speed.

| Scenario label | Offered requests | Maximum simultaneous requests | Target requests/s |
|---|---:|---:|---:|
| 1 | 12 | 2 | 4 |
| 2 | 24 | 4 | 8 |
| 8 | 96 | 16 | 32 |
| 128 | 256 | 32 | 64 |

The table is the original **stress** profile. The default admitted profile
(`--fixture-load admitted`) retains offered request counts, caps concurrency
at six and target rate at 16 requests/s; this is below the existing
per-tenant stream cap of eight. It does not change gateway policy. The
explicit stress profile retains the original concurrency/rate and may return
429 or local drops, especially at scenario 128. To measure overload:

```sh
python3 benchmark_serving.py fixture --scenario 128 --fixture-load stress > fixture-128-stress.json
```

The report includes the fixture load label. Neither fixture mode is GPU
scaling evidence. Each request is offered on a fixed schedule; a full client concurrency slot
causes a recorded local drop (not an invisible wait or a silent retry). This
mode requires no GPU, cloud, token or model download. A report can be valid
but incomplete; exit code 2 means loss/uncertain or an ineligible comparison.

## Reviewed HTTPS endpoint measurement

Only run on an explicitly approved, isolated benchmark tenant/workspace
with sufficient quota, monitored backend receipts, and reviewed model,
tokenizer, engine, GPU inventory and runtime configuration. Supply a secret
through the environment (never put it in the config or command line). Example
operator-owned configuration with illustrative values, **not real hardware
or actual pricing**, replace digests with your reviewed immutable records:

```json
{
  "schema": "gf-serving-benchmark-v1",
  "scenario_gpu_count": 8,
  "model": "reviewed-model",
  "model_artifact_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "tokenizer_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "runtime_label": "reviewed-runtime-A",
  "runtime_review_sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
  "hardware_review_sha256": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
  "environment_review_sha256": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
  "cache_state": "cold",
  "endpoint": "https://approved-gateway.example.invalid",
  "token_env": "GF_BENCH_TOKEN",
  "ca_file": "/operator/approved-ca.pem",
  "requests": 96,
  "concurrency": 16,
  "offered_rps": 32,
  "per_request_deadline_s": 30,
  "global_deadline_s": 120,
  "slo": {
    "e2e_s": 20,
    "ttft_s": 2,
    "tpot_s": 0.1,
    "attainment_fraction": 0.95
  },
  "hourly_total_usd": null
}
```

```sh
python3 benchmark_serving.py run --config /operator/reviewed-bench.json \
  --confirm-isolated-benchmark > baseline.json
```

HTTPS only (fixture accepts literal loopback HTTP); no redirects, no ambient
proxies, no endpoint discovery; fixed generation operation, bounded generated
prompt lengths, output limits, deadlines, stream bytes, concurrency and number
of requests. System DNS/TLS validation and trusted operator-configured CA
remain the endpoint trust boundary. Use a private controlled network. Network
deadlines are client observations; an upstream can still execute after a client
disconnect. Inspect the tenant ledger and outstanding work, don't retry
blindly. Unknown external execution is not a success or a price saving.

Report definitions:

- P50/P95/P99 on completed authoritative receipt samples, plus explicit
  sample counts. Client TTFT is first nonempty text SSE arrival. TPOT is
  first-to-last visible text arrival divided by returned output tokens minus
  one; if fewer than two tokens or the events were coalesced, unavailable.
  It is not individual token engine timing.
- Offer target is the specified rate; the report also includes actual offered
  over whole run, achieved request throughput, status counts (including
  local offer drop, 409 dedup, duplicate successful receipt, HTTP error,
  missing terminal/usage, timeout). Only terminal SSE and authoritative
  usage with matching response identity count as successful.
- Confirmed input/output tokens and their per-second rates use successful
  returned usage, not invented token counts or tokens from failed requests.
  With failures these are lower bounds, not total engine work.
- SLO requires E2E, TTFT and TPOT, and counts all offered requests, including
  failures, drops and missing telemetry. Missing metric is not a pass.
- Cost is only an explicitly supplied total hourly USD rate for the full
  reviewed allocation times observed run duration; if absent, no monetary
  estimate. Cost per million confirmed output tokens can include the cost
  of failed requests. This is not the bill, excludes costs not supplied, and
  should not be treated as commercial pricing.
- Reports include scenario label and review/model/tokenizer identifiers,
  not actual prompts, output, receipt IDs, keys or endpoint. Hardware
  attestation is false: declaration of 1/2/8/128 cards is not evidence they
  were physically present or serving.

## Controlled comparison

Change only the runtime under review, with same hardware and host/network
conditions, model weights and tokenizer, sampling, offered workload and
SLO. Repeat both runs, alternate order, separate warm/cold runs, and preserve
the reviewed runtime configuration and actual hardware evidence separately.
Record actual GPU inventory/topology in the hardware review and client/network, software and configuration conditions (except the compared runtime) in the environment review. Use their SHA256 identifiers and a declared cold/warm state; uncontrolled cache state cannot pass the comparison guard. The report comparison checks common profile/workload fingerprints and token
work totals; it cannot attest to external conditions or a manually altered
report.

```sh
python3 benchmark_serving.py compare baseline.json candidate.json
```

Guard rejects improvement claims if a run lost/duplicated any request,
missed SLO, lacked required latency telemetry or token work differed.
Measured rate deltas remain descriptive; one pair isn't statistical evidence.
Do not compare fixture results with GPU results, or claim 128 GPU scaling
without physical acceptance. No engine patent rights or hardware
performance are established by this benchmark.

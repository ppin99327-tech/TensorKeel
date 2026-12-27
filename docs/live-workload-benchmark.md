# Real workload comparison procedure

Use only an approved, isolated whole-card GPU test deployment and a disposable
tenant with enough quota; do not use production traffic or reuse user prompts.
Review the exact model weights and tokenizer, test-image digest, driver/runtime
versions and deployment topology. Run the same fixed prompt mix against two
separately approved policy deployments, one at a time. Keep the model/revision,
GPU count, network, cache warm-up, batch limits and concurrency unchanged.
Run multiple repetitions in alternating order and report all runs, including
errors and any unfinished jobs. Do not infer physical GPU or model correctness
from HTTP responses alone.

```sh
# Provide tenant token through an existing environment/secret mechanism.
# Replace private endpoint and profile with the lab's reviewed values.
python3 benchmark_live.py --endpoint https://private-test-hub.example.invalid \
  --profile llm --jobs 48 --concurrency 4 --token-env GPU_FABRIC_BENCH_TOKEN \
  --ca-file /path/to/lab-ca.pem --confirm-isolated-benchmark
```

Use 1, 4, 8, 16 and 32 concurrency runs as appropriate to the reviewed quota
and model. The tool bounds requests (500), active concurrency (32), individual
deadlines and overall scheduling deadline. The exact workload hash binds
both policies to the same generated prompts, without storing token or model
output. It reports successes/errors, client P50/P95 completion time including
polling resolution, service-reported engine TTFT and queue delay when present,
and aggregate successful requests/s. Token throughput is reported only when
all requests completed and every completion had valid bounded token usage.
The token metric comes from the service, not an independent tokenizer.
A deadline/cache pressure can leave in-flight jobs; dispose of the isolated
tenant only after reconciling its ledger. The tool never cancels customer jobs.

Collect read-only hardware evidence separately with the existing
[kubernetes gate](kube-gpu-gate.md), [hardware acceptance](hardware-acceptance.md)
and [monitoring](monitoring.md) workflows. Record GPU memory and utilization
samples by device, including Xid/ECC, queue depth/age, KV cache utilization,
pinned model/revision and actual worker count. Report samples and missing
metrics, not estimated independence or a guaranteed SLO.

The benchmark client currently has an actual loopback HTTP fixture test only,
not a vLLM or model/GPU run. The separate
`python3 benchmark_vllm_policy.py` is a local scheduler scenario, not physical
GPU throughput evidence.

Optional SLO comparison: pass operator-selected `--slo-e2e-s <seconds>` and
`--slo-engine-ttft-s <seconds>` (one or both, not greater than the individual
deadline). The report counts confirmed compliant successful requests / elapsed
wall time and attainment over **all offered requests**, including rejections,
timeouts and not-started work. Missing required timing means unclassified, not
a pass. Report a lower bound and upper attainment bound; exact goodput is
null when any successful request lacks a required timing. Engine TTFT is the
reported engine-side metric, not end-to-end client TTFT; no claimed TPOT.
This metric-based validation follows the general openly documented
[goodput evaluation principle](https://github.com/kubernetes-sigs/inference-perf/blob/main/docs/goodput.md)
and [vLLM serving benchmark options](https://docs.vllm.ai/en/stable/cli/bench/serve/),
with an independent implementation and no external benchmark dependency.

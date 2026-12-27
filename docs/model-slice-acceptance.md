# Model-slice qualification (operator-run, read-only by default)

This client supports a 2- or 4-model-slice layout on each of 1–128 physical GPU parents, with a separate profile per tenant for heterogeneous models. This is trusted application-level sharing, not GPU virtualisation or hard SM/VRAM isolation.

## 1. Read-only inventory / review

```sh
# On each explicitly approved physical host, without deploying or changing GPU drivers:
python model_slice_acceptance.py collect --node lab-node-01 > gpu-node-01.json
# On an offline control machine, inspect the supplied plan, separately collected inventory,
# and a recent JSON response to GET /admin/summary from the actual deployment:
python model_slice_acceptance.py review --plan plan.json --inventory inventory.json --summary summary.json
```

Each host's collect output contains a list of GPU observations with timestamps. Merge node arrays from independently captured hosts, preserving original timestamps, names, and all UUIDs, with `source: "operator_independent_nvidia_smi"`. Do not mark synthetic data as measured. The default command with no arguments probes the current host read-only; it prints a negative result and exits 2 if no usable local GPU is found. The collect/review commands use no network.

Build plan.json from the independently reviewed configuration, not from a desired test output. One entry per parent:

```json
{
  "parents": [
    {
      "worker":"parent-worker-01",
      "gpu_uuid":"GPU-00000000-0000-0000-0000-000000000001",
      "profile":"parent-profile",
      "slice_count":2,
      "layout_sha256":"REPLACE_WITH_REVIEWED_LAYOUT_DIGEST",
      "tenant_token_envs":{"tenant-a":"GF_ACCEPT_TENANT_A","tenant-b":"GF_ACCEPT_TENANT_B"}
    }
  ]
}
```

The UUID is an illustrative placeholder. The worker profile is the Hub's parent profile; per-slice model profiles come from the digest-bound layout and must match the respective tenant policy. The reviewer checks one parent per observed UUID, exact GPU model/driver/VRAM/MIG mode and node correspondence, current (≤60 s) healthy Hub telemetry, independent inventory freshness (≤900 s), no duplicate owners or alternative slice parents, strict 2/4 slice counts, layout and lifecycle identity. It never independently establishes the trustworthiness of an operator-supplied file; verify real host identity and provenance separately.

## 2. Bounded live qualification, opt-in only

Use a dedicated, isolated and authorized staging deployment with empty test queues, reviewed model images/weights and tenant quotas. Set each environment variable from the corresponding dedicated tenant credential and `GF_ACCEPT_ADMIN` to a scoped operator/viewer credential for summary and aggregate completion reads. Do not put values in the plan, command history or output file.

```sh
python model_slice_acceptance.py live --plan plan.json --inventory inventory.json \
  --endpoint https://operator-approved-staging.example --confirm-isolated-live \
  --deadline-s 300 --concurrency 8 --slo-e2e-s 60 > qualification.json
```

This submits **one short synthetic nonstreaming job per selected tenant** (at most 512 distinct jobs; replay with same idempotency key), concurrently up to 16 jobs. HTTPS with verified certificates is mandatory; no redirects or network proxy fallback. This operation may consume real GPU time; only the operator can authorize it. An unconfirmed/timed-out run may leave work running: inspect its returned receipt IDs under the approved test tenant. No termination, fault injection, drain, maintenance or recovery operation is executed.

Checks: tenant credential identity, profile, exact idempotency receipt, same-parent cross-tenant read denial, successful terminal receipt, positive completion-token count, nonstreaming client-observed E2E p50/p95 and selected SLO Goodput, pre/post slice lifecycle generation, and exact per-worker aggregate completion deltas on the same accounting day. Isolated ledger and unique ownership are essential; counts do not cryptographically bind each job to a physical parent. Goodput is client-observed successful requests meeting the E2E threshold, not a production throughput guarantee. TTFT is unavailable on this nonstreaming model-slice path and is not fabricated.

## Evidence and limitations

Local execution of `python model_slice_acceptance.py` recorded `evidence/model-slice-local-hardware-probe.json`: no usable local NVIDIA observation. Fixture tests exercise 1, 2, 8, 16, 32, 64 and 128 parents (four heterogeneous model slices each), legacy layout, invalid evidence rejection and a mocked two-slice authorization/receipt flow. These are not real GPU qualification. No external service deployment or paid resource was used.

Actual model processes require independent real-host confirmation of distinct model weights, process identity, concurrent device memory, GPU kernel execution and model correctness. This harness does not prove hard memory isolation, transparent slicing, throughput at scale, physical fault handling, or real Kubernetes/PostgreSQL HA. Results always state `physical_gpu_attested: false`. The existing local enterprise rehearsal covers logical fault handling only.

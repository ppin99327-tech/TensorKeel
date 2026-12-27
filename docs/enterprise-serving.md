# Enterprise model-serving plane (0.40.0 preview)

Designed for dedicated NVIDIA whole-GPU model servers separately from the
existing static Worker application pool. Do not enroll the same physical
resources in both pools. No CUDA interception, HAMi, MPS/MIG, VRAM swap,
or arbitrary tenant CUDA execution. No claim of patent/FTO clearance.

## Deploy, scale and access

- Administrator reviews model files, licenses and immutable engine image,
  dedicated node pool, private TLS identities, per-replica credentials.
  The service plan GUI uses approved templates or a validated advanced
  proposal. Saved desired-state records have optimistic generation guards,
  preserve history and support scale, stop, update and rollback.
- Get/read/export plan; actual apply is deliberately a separate authorized
  [serving lifecycle operator CLI](serving-lifecycle.md), dry-run by default,
  one explicitly approved replica at a time after verified router drain.
  Negative checks prohibit mixed Worker pool, unknown GPU occupancy, and
  unapproved namespace/pool. The current dedicated deployment template is
  vLLM only. Other compatible engines must be separately deployed/reviewed.
  No automatic Kubernetes apply or router activation from the browser.
- The [serving engine router](serving-engines.md) uses model identity,
  health freshness, queue pressure and local capacity. Optional tenant-
  scoped prefix fingerprint affinity is a tie-break only, not actual KV
  cache sharing or proven cache hit. No retry after dispatch. Durable
  ledger additionally bounds replica inflight across all gateway processes.
  No live distributed multi-GPU model runtime or native RDMA transport.
- `python3 serving_autoscale.py --state reviewed-state.json --samples observed.json --policy reviewed-policy.json`
  takes bounded, fresh same-generation samples with exact healthy count,
  running and waiting plus operator policy min/max/thresholds/consecutive/
  cooldown/last-scale time. Outputs a proposal to change one replica;
  missing/stale/unknown health or queue blocks scaling. No automatic
  mutation. Sample format: `{observed_at,generation,healthy,running,waiting}`;
  policy: `{min_replicas,max_replicas,queue_high,queue_low,consecutive,cooldown_s,last_scale_at}`.
- [OpenAI and Anthropic compatibility subset](serving-protocol.md).
  Require one tenant key and unique Idempotency-Key per POST; unsupported
  tools/parameters rejected, OpenAI text SSE has final authoritative usage,
  Anthropic Messages text nonstream; no fabricated start counts. OpenAI
  Vision accepts narrowly bounded inline PNG only on explicitly reviewed
  vision-capable engine; no remote URLs, JPEG, or vision streaming.

## Enable explicitly

The two `deploy/serving-*.example.json` files are **nonproduction examples**.
Replace all sample names, addresses, image/manifest/review digests, paths,
credentials, pool and model capacities with approved actual values. Example
addresses and digest values do not prove a review. Endpoint credentials are
passed by environment reference; never add tokens directly to a config file.

Gateway startup (example; existing Hub credentials/config still required):

```sh
python3 gateway.py --config cluster.example.json --postgres-env GF_HUB_DSN \
  --serving-config /reviewed/serving-config.json --serving-postgres-env GF_SERVING_DSN \
  --serving-templates /reviewed/serving-templates.json
```

Use a distinct PostgreSQL database/schema and reviewed access policy for
serving, TLS for network binds, dedicated admin access, backups and WAL
recovery for **both** ledgers. Existing Hub DR backup covers its own schema
only; serving-specific multi-site backup/restore requires qualification.
Config policy hash prevents incompatible concurrent gateways. Keep
operator config and referenced CA/token files private. Health checks do
not attest GPU/node identity; the operator must verify endpoint ownership,
hardware and image/license before enabling routes. The feature is disabled
by default and in commercial mode until independent approval.

## Governance

Existing Hub roles and token projection/rotation remain. Serving workspace =
explicit configured tenant and model allowlist. Administrators may issue
read, submit or full serving-only keys (1–90 days, one-time plaintext,
hash-only DB, revoke/expire). They cannot authorize static jobs or admin.
Config policy fixes per-model context, input bytes, batch and concurrent
limits and per-tenant daily tokens, daily requests, minute rate, concurrent
limit. Each request reserves full reviewed context per batch before
dispatch: conservative, not invented tokenization. Valid engine usage
settles actual tokens; missing/ambiguous usage conservatively retains
reservation. Duplicate request IDs never dispatch twice; response replay
is not supported. Ambiguous jobs remain held until upstream is verified
stopped by administrator (no blind quota refund); no automatic execution
retry. Keys, request IDs, timestamps, model, tenant, counts and performance
are audited; no prompt/image/response or raw key saved in serving ledger.
Never introduce unreviewed tenant-addressable URLs. Documented tenant quotas
are separate from static Worker workload quotas; assign dedicated capacity
and budgets. Rate window and concurrency caps apply across a shared PG
ledger, not across cache/engine clusters independently. Capture actual
engine usage and timings; TTFT/TPOT when known, not inferred on nonstream.
Token charges are resource accounting, not invoices or financial pricing.
Optional serving metrics appear on the existing authenticated /admin/metrics endpoint; see [serving rules](../deploy/monitoring/serving.rules.yml). Shared database gauges must not be summed across Hub replicas. No missing timing is replaced with zero. Active/uncertain receipts are never auto-deleted. Retention and backup
capacity policy needs operator review before multi-client production.

## Model distribution

[Shared repository/cache](model-distribution.md) opt-in operator trusted
POSIX directory, immutable hash/manifest, verify partial resume, safe
incremental reuse and atomic publication. To enable GUI publish/fetch:
add `--model-repository-root` and `--model-cache-root` together with
existing model staging/store roots. Only administrator, no tenant paths.
NFS/SFS supported only as trusted POSIX mount contract; actual cross-host
locking, performance and durability must be acceptance-tested. No automatic
weight downloads, model execution or deployment activation.

## Acceptance

Run `make smoke`, with isolated PostgreSQL test DSN for real database cases.
Run `python3 ui/serving_browser_smoke.py` for actual GUI/HTTP with fixture
engines. Fixture output/model IDs and synthetic PNG are NOT measured
vLLM/SGLang/llama.cpp GPU inference. Current GPU-compatible model image,
actual SDK/client integration, production orchestration, autoscaling
execution, multi-physical host failover, raw model performance, actual
RDMA/NCCL, and commercial/legal approvals remain separate gates.

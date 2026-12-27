# Request locality and controlled cold transitions (opt-in)

This feature is a serving **routing hint**, not a KV cache fabric. An engine
may reuse its own prefix cache if its reviewed deployment enables and supports
it. Fabric does not inspect, copy, transfer or swap GPU tensors; does not
promise cache reuse, tokenizer equivalence, GPU isolation, or live migration;
and does not automatically change any engine startup option. Engine prefix
caching and isolation must be separately reviewed (especially shared
endpoints). Use dedicated tenant engines for strict tenant cache separation.

## Durable request locality

In the existing `gf-serving-plane-v1` configuration, add:

```json
"kv_affinity": {
  "secret_env": "GF_SERVING_LOCALITY_SECRET",
  "ttl_seconds": 120,
  "max_entries": 4096,
  "max_tenant_entries": 128,
  "prefix_bytes": 512,
  "warmup_replicas": {}
}
```

Use a randomly generated 32-byte secret, represented as 64 hexadecimal
characters, provided through your reviewed process-secret mechanism. Do not
commit or disclose the secret. All Hub replicas using the same serving ledger
must receive the same secret. Secret rotation requires coordinated Hub restart;
old hints become unreachable and expire, and are never used as fallback. Disable
the existing optional legacy local-only `router.prefix_affinity` when enabling
the durable version. Default configurations remain unchanged. The existing
ledger configuration fingerprint requires coordinated config review and change,
not hot modification by a tenant.

The gateway computes server-side HMAC-SHA256 over a bounded leading byte
sequence plus authenticated tenant, model alias, operation and role. Inputs
shorter than 32 bytes, embeddings, rerank and multimodal requests are skipped.
For chat only the first plain-text message is used, preserving its exact role;
no approximation or delimiter collision across messages. These are byte
prefixes; no tokenizer boundary or upstream block size claim is made. No prompt,
output, plain-text prefix or raw prefix digest is persisted or shown in public
responses; HMACs in the private DB should nevertheless be treated as sensitive
pseudonymous identifiers. With an existing tenant admission, successful
authoritative usage settlement writes the HMAC-to-replica hint in the same
transaction. The database server clock, transaction serialization, expiry and
per-tenant/global limits bound it across Hubs. No benefit is assumed on failed,
unconfirmed or abandoned requests. An expired hint is ignored, and physical
storage is swept opportunistically upon successful writes within the hard
cardinality cap; there is no claim of instantaneous erasure at TTL expiration.

Hints can break ties only after eligibility, admission gates, fresh health,
capacity, queue pressure and known-vs-unknown queue measurements. Ledger
capacity and gate checks still happen before actual dispatch. The durable gate
revision invalidates hints across managed stop/reconfigure/reactivate cycles;
observed health failures, ambiguous dispatch and explicit cold transitions
invalidate the replica generation and remove its hints. Requests bound before
the invalidation cannot repopulate the new generation. For a static endpoint
restarted externally without an observable health failure, an operator must
invalidate the hints; a silent process replacement cannot be detected from
ordinary HTTP health. Even with a fresh hint the engine can evict its cache at
any time. No request retries or rerouting after dispatch are added.

The authenticated operator status reports only aggregate recent eligible hint
count, TTL and cap, not keys, identities or claimed cache hit counts.

## Local operator CLI

Use the **same** reviewed serving plane and dedicated PostgreSQL ledger as the
running Hub, with credentials in environment references. Save an
operator-controlled local JSON (no inline secret):

```json
{
  "schema": "gf-serving-locality-config-v1",
  "serving_plane": { "...": "complete existing serving-plane configuration" },
  "tenant_ids": ["example-tenant"],
  "pg_dsn_env": "GF_SERVING_DB_DSN"
}
```

Read-only aggregate status:

```sh
python3 kv_affinity.py --config /operator/config/locality.json status
```

Mark a replica cold before maintenance/restart, or after a confirmed external
replacement. Only the routing generation changes; no engine cache flush is
attempted, and no admission, request settlement, GPU process or filesystem is
modified by this command:

```sh
python3 kv_affinity.py --config /operator/config/locality.json cold replica-a --execute
```

Use the existing managed serving controller and apply guard for deny/drain,
confirmed stop, restored placement/readiness, activation. The new replica is a
cold start; do not pretend that outstanding requests or KV cache migrated.

For optional warmup, review the exact **public, non-sensitive** leading prefix
and explicitly allow its SHA256 in `warmup_replicas` e.g.
`{"replica-a":["<64 lowercase hexadecimal SHA256 of exact prefix bytes>"]}`.
This is an approval digest of public test input, not an index of private
tenant prompts. The replica must have a fixed explicit owner tenant and a
supported vLLM, SGLang or llama.cpp generation operation. Prefix input is 32–2048
UTF-8 bytes, bounded to one normal application completion/chat generation
(`max_tokens=2`); it uses the owner's quota/rate limit, live health and the
same durable serving receipts and gate. Chat sends this prefix as the system
message. Use a unique lowercase 32-hex operation ID:

```sh
python3 kv_affinity.py --config /operator/config/locality.json warm replica-a completion \
  --operation-id 1234567890abcdef1234567890abcdef --execute < /operator/reviewed/public-prefix.txt
```

The CLI never prints prompt or generated result; it reports the receipt,
authoritative usage and `request_completed_cache_unverified`. No replay on
failure: inspect the receipt first. Only a successfully settled request
produces locality evidence. An actual engine warmup benefit must be measured
with reviewed engine telemetry and workloads; the bounded HTTP command does not
guarantee a cache hit. There is no GUI/API path for tenant-provided warmups,
arbitrary URLs or arbitrary CLI engine commands.

## Verification scope

Tests use actual local HTTP fixture engines, real durable transaction paths,
expiry/cardinality checks, cross-tenant separation, gate revision fencing,
cold-generation races, failure rejection, ordinary serving usage and operator
warmup idempotency. Run `python -m unittest discover -s tests -p test_kv_affinity.py -v`.
Set `GPU_FABRIC_TEST_PG_DSN` only to an isolated disposable PostgreSQL test
server to exercise cross-Hub sharing and real CLI. Fixtures do not demonstrate a
GPU engine cache hit, physical GPU behavior, any third-party patent clearance,
or multi-host network/KV transport.

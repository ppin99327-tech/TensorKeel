# Reviewed private inference engine adapters

TensorKeel can route an authenticated application's text inference request
to explicitly enrolled private OpenAI-compatible HTTP endpoints. The
supported adapter labels are **vLLM**, **SGLang**, **llama.cpp** and a reviewed
**custom OpenAI-compatible** service. The labels declare which integration an
operator intends to use; they do not attest vendor binaries or establish GPU
hardware/runtime acceptance.

The operator starts, isolates, configures and reviews each actual engine,
model, driver, dependency, license and resource limit separately. This
adapter does not download or launch an engine, expose CUDA, virtualize a
device, or automatically provision/switch GPUs. The existing whole-card
Worker scheduler remains separate. This release supports text completion/chat, float embeddings, reranking and
strict opt-in **inline PNG-only** non-streaming vision chat on explicitly
reviewed vision-capable replicas. JPEG, remote image URLs/files, other
multimodal content, tools and vision streaming are rejected rather than
passed through; do not advertise unsupported model capabilities. Anthropic streaming needs authoritative input-token accounting
at start, which these generic upstream adapters do not claim.

## Operator configuration

The serving-plane configuration wraps this router object. Example
**illustrative loopback fixtures** (not running real engines, credentials,
models or actual hardware profiles):

```json
{
  "replicas": {
    "text-a": {
      "engine": "vllm",
      "endpoint": "http://127.0.0.1:8000",
      "model": "reviewed-text",
      "upstream_model": "exact-reviewed-served-model",
      "capabilities": ["completion", "chat"],
      "max_inflight": 4,
      "max_context": 8192,
      "max_input_bytes": 65536,
      "health_path": "/health",
      "queue_metrics": {
        "running": "vllm:num_requests_running",
        "waiting": "vllm:num_requests_waiting"
      }
    },
    "embedding-a": {
      "engine": "sglang",
      "endpoint": "http://127.0.0.1:8001",
      "model": "reviewed-embedding",
      "upstream_model": "exact-reviewed-embedding",
      "capabilities": ["embedding"],
      "max_inflight": 2,
      "max_context": 4096
    }
  },
  "prefix_affinity": false,
  "health_ttl_seconds": 15
}
```

Production private network examples must use HTTPS and an explicit,
operator-approved pinned IP. The hostname is still verified by the TLS
certificate/SAN with standard hostname verification; the connection
does not resolve the hostname again. `endpoint` is an origin only. Example
operator fields (replace every value with an actual reviewed endpoint):

```json
{
  "endpoint": "https://engine.internal.example:8443",
  "connect_ip": "10.20.30.40",
  "ca_file": "/approved/private-ca.pem",
  "token_env": "GF_ENGINE_A_TOKEN"
}
```

- Literal loopback HTTP is allowed for a local development/sidecar fixture;
  all non-loopback connections require HTTPS. Only loopback,
  RFC1918 IPv4 and ULA IPv6 destination IPs are accepted. Public,
  link-local/metadata, wildcard, embedded credentials, arbitrary paths,
  redirects, proxies and tenant-provided host/URL inputs are disallowed.
- The optional secret is read only from the operator environment variable
  at construction. Do not expose the engine configuration, endpoint or
  credentials to ordinary tenants. Status reports contain only safe
  replica identity, public model alias, capacities and health/counters.
- The exact upstream model ID must appear in `/v1/models`. By default
  `/health` must also succeed; set `health_path` to `null` only for a
  reviewed compatible endpoint which exposes model listing but no health
  route. `/healthz` and `/readyz` are also accepted.
- Declare only operations your tested engine endpoint actually supports.
  Completion uses `/v1/completions`, chat `/v1/chat/completions`, embedding
  `/v1/embeddings`. Rerank defaults to `/v1/rerank`; an operator can
  explicitly select `/rerank` or `/reranking`. Response schemas must
  still match the normalized interface; arbitrary upstream paths and
  vendor-specific response shaping are not supported. Engines may differ
  in supported parameters and SSE usage behavior; qualify the exact version.
- Optional `queue_metrics` identifies two exact, reviewed Prometheus
  metric names for running/waiting counts. They are scraped at `/metrics`,
  bounded and conservatively max-aggregated across matching label series.
  Missing or malformed configured metrics fail the health probe. Never
  assume unknown metrics are proof of an empty engine queue.
- Optional per-replica `tenant` binds that endpoint to exactly one tenant.
  Optional router `tenant_models` and `tenant_max_inflight` can add
  local authorization/concurrency constraints; the enclosing serving plane
  enforces durable tenant policy and cross-Hub quotas separately.

Requests are text-only normalized objects whose model alias, operation,
context estimate, request byte size and capabilities are checked before a
POST. The conservative UTF-8-byte/context budget is **not** tokenization
or exact VRAM/KV capacity; real usage and physical runtime qualification
are mandatory. For embeddings the per-input context limit and overall wire
budget are bounded; for rerank the query+largest-document proxy is bounded.

### Bounded inline vision chat

Vision is a separate reviewed capability on a chat replica, never an
implicit role of a text-only server. Configure `"capabilities":
["chat","vision"]`, an operator-reviewed positive
`"vision_context_units"` per image (a conservative admission proxy, not
model tokenization), and a suitable `max_input_bytes` up to 524288. The
enclosing model/tenant policy must also permit that request size and
context. The normalized user message may carry exact text and
`{"type":"image_url","image_url":{"url":"data:image/png;base64,..."}}`
blocks. Only a user role can carry image blocks. The engine receives the
same validated inline URI, not a URL selected or fetched by TensorKeel.

The parser accepts at most two images per request, 128 KiB decoded each,
512 KiB total serialized request, dimensions at most 2048 each and
1,048,576 pixels per image. It requires canonical padded base64, a
non-interlaced 8-bit PNG (grayscale, RGB or their alpha variants), valid
IHDR/IDAT/IEND ordering and CRCs, and bounded zlib inflation of exactly the
declared scanline length with valid filter bytes. Ancillary/unknown PNG
chunks (including compressed metadata), JPEG and other formats are
intentionally rejected. Export a stripped, standard PNG if necessary.
There is no pixel/model execution during validation and no external fetch.
This narrows exposure but cannot attest the downstream image decoder,
vision model, token budget or GPU capacity; qualify those separately.
Vision requests do not receive prompt-prefix affinity and cannot stream.

## Scheduling and failure semantics

The router checks fresh model/health identity and configured queue telemetry.
A replica whose health is stale, failed, busy or over the waiting threshold
cannot take a reservation. Local in-flight counts and observed upstream
running/waiting metrics influence the load score. If telemetry is absent by
policy, routing uses measured local in-flight counts only; it does not
fabricate a remote queue observation. Timestamped health expires, and
concurrent health probes are bounded.

Optional prompt-prefix affinity is a **tie-breaker after capacity and queue
pressure**, never a hard reservation or proof of an actual cache hit. It
retains only a process-secret HMAC of a bounded prefix scoped to tenant,
model and operation, never the original prompt or KV tensors. The mapping
is bounded to 4096 entries and 5 minutes; another tenant using the same
text never inherits that affinity. This project neither reads nor moves
any engine KV tensors and implements no cross-tenant KV sharing or direct
transfer. Shared upstream engines must separately disable unapproved
prefix caching or demonstrate appropriate model/tenant isolation; use
tenant-bound endpoints if such isolation is required. The router cannot
attest upstream cache policy.

A selected reservation dispatches **at most one** POST. The transport
never retries another endpoint after a failure, accepted request or partial
output. A connection failure before sending a request is separately marked
`dispatched=False`. After POST sending begins, an error/timeout/cancellation
is conservatively marked `dispatched=True`; the durable plane must retain
uncertain resource/budget state until reconciliation. A local release is
only router bookkeeping, not proof that the remote inference stopped.
Connections have absolute read/dispatch deadlines and bounded request,
response, SSE line and result sizes.

For streaming, valid SSE deltas are emitted in order. A successful final
result requires a terminal finish reason plus `[DONE]`. No new tokens
or conflicting terminal usage are accepted after finish. Earlier
progressive usage is never treated as authoritative final accounting; only
validated usage at or after terminal finish is returned. If an engine
omits usage, the adapter returns `None`, not invented token counts; the
durable quota/settlement layer must decide how to hold uncertain budget.
Pre/post-dispatch errors expose safe code/status only, never raw engine
bodies or credentials.

## Integration/callable interface

```python
router = ServingRouter(operator_router_config)
router.refresh_health()  # no engine POST, bounded verified private probes
lease = router.reserve(authenticated_tenant, normalized_request)
try:
    replica_id = lease.replica_id
    # Durable serving-plane quota and cross-Hub replica binding occur before dispatch.
    result = router.invoke(lease, normalized_request)
finally:
    router.release(lease)
```

For normalized `stream=True`, use `router.stream(lease,normalized_request)`
and consume its iterator: `{"type":"delta","text":"..."}`, then
`{"type":"done","result":{...}}`. The engine may not know authoritative
input counts at the start; the enclosing protocol emits its own start
event. Close the iterator on abandonment and release the reservation in
`finally`. For standalone integration,
`execute(tenant,request,emit=callback,timeout_seconds=30)` wraps that
sequence. Successful results carry public model alias, request identity,
generation text/finish or embedding/rerank fields, validated usage,
replica/engine labels and wall/first-token timing (internal labels are not
tenant-facing endpoint credentials).

## Local tests and qualification limit

```sh
python3 -m unittest discover -s tests -p 'test_serving_engines.py' -v
```

These tests use actual private loopback HTTP processes/servers with synthetic
OpenAI-compatible responses declared for four engine types. They validate
dispatch shapes, response validation, actual pinned local HTTPS and
certificate rejection, model/tenant/queue/capacity selection,
prefix-affinity isolation, synthetic inline PNG forwarding only to the
vision-capable endpoint, SSE, deadlines and failure/no-retry behavior.
They do **not** run vLLM, SGLang or llama.cpp binaries, model weights, CUDA,
real GPUs, production TLS infrastructure or hardware throughput. Actual
engine-specific private API and GPU acceptance remain required.

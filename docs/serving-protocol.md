# Model serving compatibility (bounded text and opt-in inline PNG subset)

TensorKeel exposes a constrained compatibility layer for **operator-reviewed
local model aliases**, not a proxy to OpenAI or Anthropic services. It uses the
existing authenticated Hub tenant roles, explicit serving-model allowlists,
quota/reservation ledger and approved engine registry. No provider API keys,
caller-controlled endpoints, model URLs or unreviewed weights are accepted.

## Supported operations

| Method and path | Supported request subset |
|---|---|
| `GET /v1/models` | Visible model aliases for this tenant, tenant/full or tenant/read |
| `POST /v1/chat/completions` | Plain-text system/user/assistant messages; opt-in inline PNG user content, one result, output-token limit, temperature, top_p, up to four stop strings, optional text-only SSE |
| `POST /v1/completions` | One text prompt, same generation options and SSE |
| `POST /v1/embeddings` | One text or up to 32 texts, float vectors only |
| `POST /v1/rerank` | Explicit TensorKeel extension, query, up to 64 text documents, top_n |
| `POST /v1/messages` | Anthropic-style text system/user/assistant messages, explicit `max_tokens`, temperature/top_p; non-streaming by default |

Every POST requires exactly one `Idempotency-Key` (1–128 ASCII letters,
digits, `_.-` and starting alphanumeric). Omit unsupported fields rather than
expecting them to be ignored. SDK clients can add the header explicitly;
production clients should reuse the same identifier when checking/retrying an
ambiguous response. The compatibility adapter never automatically retries an
accepted or ambiguous engine call. All operations also obey the model's tighter
configured limits; the protocol caps are not physical memory guarantees.

Use `Authorization: Bearer <TensorKeel tenant token>`, or the explicitly
supported Anthropic `x-api-key` equivalent (never provide both). Existing
enterprise identity mode retains its separate explicit header. Anthropic clients
must send `anthropic-version: 2023-06-01` and no beta extensions. Full/submit
roles can POST; read/full can list models. Neither worker nor administrative
credentials become inference tenants.

Unsupported features are explicitly rejected rather than silently ignored:
remote images, JPEG or other image formats, Anthropic image blocks, audio, tools/functions, tool roles, developer roles,
reasoning and structured outputs, arbitrary model URLs, multi-choice generation,
embedding token-ID inputs/base64/dimension override, request metadata, Anthropic
stop sequences and beta extensions. No OpenAI Responses API, batch APIs,
Anthropic tool-use or general SDK parity is claimed.

## Opt-in OpenAI inline vision

Vision is disabled by default. A reviewed model alias must advertise both
`chat` and `vision`; `/v1/models` lists these public tenant-visible capabilities.
The serving engine registry must route images only to an explicitly reviewed
vision-capable replica. Existing text-only aliases never acquire vision rights
merely because another engine supports it.

Only user messages may contain ordered mixed blocks:

```json
{"role":"user","content":[{"type":"text","text":"Describe the image."},{"type":"image_url","image_url":{"url":"data:image/png;base64,<canonical PNG base64>"}}]}
```

Images use the shared router validation function: canonical padded base64,
non-interlaced 8-bit stripped PNG (only IHDR, IDAT and IEND chunks; no ancillary metadata), at most 128 KiB decoded per image, at most two images
per request, dimension at most 2048 pixels and at most 1 megapixel. PNG chunk,
CRC, row-filter and bounded inflate checks run before any engine dispatch. The
entire request JSON is limited to 512 KiB, and model policies may set a smaller
input budget; existing 64 KiB text limits remain. Text-only block arrays are
normalized to plain text; mixed blocks retain their order and validated inline
URI. No network image retrieval, file access, URL redirects, detail extensions,
JPEG, arbitrary binary data, or image output are supported. Anthropic vision and
vision streaming are refused before dispatch. These are protocol/input-safety
checks, not GPU model vision quality or physical device verification.

## Streaming and accounting

OpenAI chat SSE emits initial role, text deltas, one terminal finish reason,
optional authoritative usage-only chunk when `stream_options.include_usage`
is true, then `[DONE]`. Completion SSE emits corresponding text chunks.
No fabricated input/output counts are emitted; an engine that only reports
usage at completion may omit it during streaming. Missing/malformed terminal
usage, mismatched text, duplicate terminal events, or incomplete transfer
produce an error event and **no successful completion sentinel**. The adapter
closes its engine iterator on HTTP disconnect, including before the first wire
frame; the serving ledger owns settlement and uncertain-execution accounting.

Anthropic SSE is implemented for an expressly enrolled `anthropic_stream`
capability only, with authoritative input-token count at stream start, one
content block, final output usage and `message_stop`. The current reviewed
engine bridge supplies prompt usage only at the end, so it does **not** enroll
that capability. `stream:true` on `/v1/messages` consequently fails before
engine invocation; use non-streaming. A fixture verifies the event format,
not a claim of live Anthropic streaming on current engine deployments.

## Adapter/plane boundary

`ServingProtocol(plane).handle(method,path,headers,body,principal)` returns
`ProtocolResponse(status,content_type,body,stream)` where body is JSON or
stream is a closable bytes iterator. The gateway must close the iterator in
its HTTP handler's `finally`, even if no frame was written. Body is a strict
JSON object already parsed by the gateway; limits are rechecked here.

The plane implements `models(tenant)`, `invoke(tenant,request,idempotency_key)`
and `stream(tenant,request,idempotency_key)`. Request normalization includes
`model, operation, input, stream` and bounded generation controls when supplied.
The result includes `id,model,created,usage` with actual `input_tokens`,
`output_tokens`, plus generation `text,finish_reason` (`stop`, `length` or `content_filter`; Anthropic maps the latter to `refusal`),
embedding vectors or rerank results. For streaming the plane yields exactly
one `start` event containing result identity and input_tokens (nullable only
for OpenAI), text `delta` events, and one validated `done` result before closing.
Unknown engine errors are rendered generically, with no raw upstream messages,
endpoints, tokens or stack traces sent to clients.

## Verification scope

`python -m unittest discover -s tests -p test_serving_protocol.py -v` exercises
real loopback HTTP/SSE with an injected fixture: role/tenant/model denial,
text and explicit PNG fixture compatibility, remote/malformed/oversized image rejection, correct wire shapes, usage, malformed/unsupported input,
termination/errors, and iterator cleanup. It is not real model inference, GPU
performance, production identity or billback verification.

Protocol references: [OpenAI Chat](https://developers.openai.com/api/reference/resources/chat),
[OpenAI Completions](https://developers.openai.com/api/reference/resources/completions),
[OpenAI Embeddings](https://developers.openai.com/api/reference/resources/embeddings),
[Anthropic Messages streaming](https://platform.claude.com/docs/en/build-with-claude/streaming).

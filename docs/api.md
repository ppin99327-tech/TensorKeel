# API overview

All JSON requests use `Content-Type: application/json`. Scoped Bearer tokens are supplied through environment variables. Never include tokens in logs or URLs. TLS is required in commercial deployment.

- `GET /healthz`, `GET /readyz`: process and ledger readiness, not GPU-health certification.
- `POST /v1/jobs` with `Idempotency-Key`: supported profile and payload. Reusing key with different payload rejects.
- `GET /v1/jobs/{id}`: tenant-scoped status and retained result. Other tenants cannot read it.
- `GET /v1/jobs/{id}/events`: authorized SSE events; reconnect with Last-Event-ID.
- `POST /worker/register`, `/worker/heartbeat`, `/worker/claim`, `/worker/finish`: trusted worker protocol with session and lease. No arbitrary code upload.
- `POST /hardware/event`: authorized observer, scoped fault target, deduplicated event ID.
- `GET /admin/metrics`: dedicated read-only or authorized operations credential.
- For management and additional exact endpoints consult gateway.py and the regression tests. The versioned OpenAPI envelope contract is available below; detailed nested result schemas remain outstanding.

Example development job:
```json
{"profile":"matmul","payload":{"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}}
```
Expected result: `[[19,22],[43,50]]`. A lease proves accepted logical completion, not exactly-once physical execution.

## Machine-readable API contract

`GET /openapi.json` exposes the 29 current operations as OpenAPI 3.1, with bearer security, role annotations, request envelope constraints, public/tenant/operator/worker/observer distinction and response envelopes. The generated `openapi.json` must match `api_contract.py`; regenerate with `python3 api_contract.py > openapi.json`. Nested model/profile-specific payload and detailed telemetry semantics are still enforced in domain code; do not treat the envelope as a full semantic validator.

HTTP rejects ambiguous Content-Length, Transfer-Encoding, duplicate JSON keys, nonfinite values, invalid Unicode, over-deep JSON, wrong media type, extra envelope keys and overlarge bodies. A bounded connection pool defaults to 384 active accepted sockets (configurable up to 2048); saturation closes excess sockets. It is not protection from all slow-client or denial-of-service cases. Deploy trusted ingress with request time/size and connection limits. Clients must use idempotency keys, and only retry appropriate failures.

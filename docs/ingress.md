# Control-plane ingress protection (0.19)

These limits are **per Hub process**, not a distributed rate limiter or
guaranteed process RSS cap. Keep Hub behind a trusted HTTPS ingress/network
policy and enforce connection/RPS/body/header limits there too. Do not expose
the prototype directly to the public Internet.

| Control | Default |
|---|---|
| accepted connections | 384 (1–2048) |
| TLS handshake + request line/header absolute wall time | 10s (0.5–60s) |
| body upload absolute wall time after header admission | 15s (0.5–60s) |
| aggregate header bytes | 32 KiB, plus Python HTTP request line limit |
| individual JSON request | 9 MiB wire bytes |
| small body lane (<= 64 KiB) | 8 MiB concurrently reserved |
| large tenant/control body lane | 18 MiB concurrently reserved |
| separate large worker receipt lane | 18 MiB concurrently reserved |
| large bodies per principal within its lane | 1 |
| SSE | 64 total, 8 per tenant, includes named credentials under same tenant |

The accept loop checks pending input deadlines about twice a second in normal
operation. Dripping bytes cannot extend the deadline; the socket is shut down.
The phase boundary also checks the deadline before processing a completed body.
This applies to TLS handshakes and HTTP input, not arbitrary application runtime,
database transactions, or remote storage calls. A blocked accept loop/OS
scheduler can delay expiry; test on the target environment.

Body space is reserved after authentication, role/path and envelope checks,
before reading bytes. The reservation lasts through parsing, validation,
business execution and reply, released in a finally block even on
disconnect, invalid JSON or failed operation. Large tenant requests cannot
reserve the worker receipt lane. Overload returns 503 with Retry-After: 1
before executing the rejected request; callers must reuse the same idempotency
identifier/lease and back off with jitter. The absolute header/body deadline
closes a stalled socket; invalid oversized headers receive 431. Retry after
an ambiguous response must use the same identifiers.

The wire-byte limits do not model Python decoded object expansion, allocator
fragmentation, concurrent response buffers, thread stacks, storage latency or
whole-process memory. The JSON post-parse validator uses depth-first traversal
instead of allocating a second broad-array worklist. Measure memory under real
representative workloads and set K8s CPU/memory limits and upstream protection.
Large request caps may need adjustment for large legitimate batches. No
hard tenant RAM/VRAM isolation is claimed.

SSE uses a per-tenant and global cap, not only per key, and bounded event writes.
Clients resume from Last-Event-ID; slow/disconnected writers may end without a
checkpoint. A global flood of accepted sockets or privileged calls can still
affect availability. Reserve separate infrastructure/control-plane network paths
in production; multi-Hub caps do not imply a cluster-wide aggregate budget.

CLI flags: `--max-connections`, `--header-seconds`, `--body-seconds`,
`--large-body-budget-mib` (9–128 per large lane), `--stream-per-tenant`
(1–64). Tune cautiously. Existing Helm deployments inherit defaults; custom
flags may be configured in controlled deployment manifests. In authenticated
`/admin/metrics`, per-process `gpu_fabric_ingress_*` counters expose
connection/budget/stream rejections and input expiry, plus wire bytes reserved,
pending input sockets and active streams. No tenant/token labels are exposed.

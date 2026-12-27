# Model lifecycle + isolation combined local acceptance

This test deliberately combines model center, content-addressed storage,
versioned desired deployment plans, gateway serving, real TLS/hostname
verification and cache locality on the same test run. It does not create
a Kubernetes Pod or load model weights. Use:

```sh
python3 -m unittest discover -s tests -p test_model_enterprise_flow.py -v
```

Fixture inputs are two tiny synthetic Safetensors files with the same reviewed
model alias and distinct immutable content hashes. The authenticated model
center installs, publishes and fetches both via actual local disk copies. A
saved upgrade and rollback create new plan generations and explicitly leave
router admission unauthorized. Blue and beta-only green are separately
preapproved static gate identities, not an in-place identity mutation.

The actual gateway, local HTTPS fixture services and SQLite test ledger
exercise tenant-visible inference and receipts, admission sequencing,
TLS SAN mismatch, stale/busy health observations, queue override of
locality, public-prefix warmup, partial SSE uncertainty without retry,
quota charging, no cross-tenant receipt access, deny/drain before stop,
explicit uncertainty reconciliation and return to the blue endpoint.
A failed/busy fresh health probe cannot reuse the cached healthy status
as a gate activation witness. An active gate with expired health and
no successful refresh also rejects before dispatch and charges zero.

The gate evidence originates from fixture code and is not a live
Kubernetes observation. The test cannot establish:
- a completed real Kubernetes model revision rollout, GPU allocation,
  vLLM inference, actual cache hit, live tensor movement, or physical
  isolation;
- a production shared-storage deployment;
- arbitrary same-slot artifact/image upgrade: the reviewed managed gate
  identity contains the runtime/artifact digest and config fingerprint.
  Use separately reviewed immutable endpoints for controlled migration;
  a new identity requires coordinated review, not merely changing
  desired state. Weighted traffic and unattended promotion require
  additional controller/governance work;
- true distributed ledger/cluster behavior from an in-memory SQLite test.
  Existing separate PostgreSQL tests are conditional on a disposable
  real PostgreSQL DSN.

No test data, logs, prompt text or credentials are transmitted outside
loopback. Synthetic fixture compute is not a performance or patent claim.

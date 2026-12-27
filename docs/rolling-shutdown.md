# Controlled shutdown and rolling replacement (0.20)

This is a process/lease protocol, not an independently verified Kubernetes
rollout or hardware fence. Use it with the existing exclusive physical GPU
enrollment, K8s Recreate Worker deployment, and operator-controlled fault
recovery. An application departure does not certify that a GPU/power/network
device is physically stopped.

## Hub
On SIGTERM/SIGINT the process marks the local replica draining. Readiness becomes
503, health stays available briefly, new business requests receive 503 plus
Retry-After. A request that finished admission before drain may commit; a POST
still uploading its body must recheck before executing. Retain the same
idempotency key, poll ID, lease and event sequence when retrying on a healthy
replica. The listener stops accepting after a configurable propagation interval
(default 2s). Pending reading sockets are closed. Active handler count and
janitor completion are awaited before closing the database. No forced database
close under an active handler. If the deadline is exceeded, the process exits
nonzero, leaving normal DB recovery, lease fencing and ambiguous-receipt
handling to healthy replicas; it does not claim completion or auto-replay.

Flags: `--drain-seconds` (0–30, default 2), `--shutdown-grace-seconds`
(1–300, default 30), plus time for listener shutdown. Default generated Hub pod
termination grace 45s. Increase together for your actual transaction/remote
storage latency and termination behavior. A forced SIGKILL cannot execute the
protocol. For a single Hub, expect outage during replacement. HA requires the
shared primary and remaining healthy Hubs; simultaneous all-Hub shutdown is not
zero downtime.

## Worker
SIGTERM/SIGINT stops new polls, not an already in-flight claim. A claim accepted
at the signal boundary must be reconciled using the same poll ID and the batch
finished normally, with heartbeats still active. The worker sends its normal
idempotent result/lease receipt; no automatic re-execution. After the loop
completes cleanly it stops heartbeat production and calls authenticated
`POST /worker/depart` with its current session. Hub atomically refuses active,
stale or quarantined sessions, records a durable departure tombstone and audit
event, marks idle worker offline, and removes stale telemetry. Duplicate
departures acknowledge the old record without touching a new worker session.
Departed sessions cannot register again, heartbeat or claim. Previously accepted
completion receipts remain idempotent. Tombstones are retained to prevent
replay and intentionally not automatically pruned.

New Worker sessions can register once the old process is stopped; do not use a
surging worker deployment on a shared GPU. If registration, claim, finish or
departure acknowledgement is ambiguous, the Worker stops rather than assumes
successful retirement. Old lease ownership and operator remediation apply.
A bounded shutdown cannot guarantee completion of arbitrary GPU kernels, long
inference or network failures. Keep existing 300s batch-lease deadline in mind;
real runtime and network retry budgets must fit deployment grace. Forced exit
or lost heartbeat can still cause quarantine/loss and require operator action.

For optional vLLM, supervisor first requests Worker exit and keeps local engine
alive up to 390s for final results; only then terminates the engine. If the
Worker does not exit cleanly, exit nonzero. The generated Worker pods use 430s
grace. This ordering is a tested protocol via process/mocked lifecycle fixtures,
not an actual vLLM engine run.

## Mixed versions
0.20 adds the backward-compatible worker_departures table and endpoint. Roll
all Hubs to 0.20 and verify their version/contracts first, then replace Workers
one at a time with enough spare capacity. Old Hubs do not know the departure
endpoint or tombstones; mixed-version retirement/registration is unsupported.
Do not roll back to old code after departure records exist without a coordinated
offline recovery review. Application schema marker remains 1 (additive table);
commercial signed review must be renewed for this version. For a new version
with incompatible policy, use the documented offline migration process rather
than forcing a mixed-policy rollout.

Verify at each step: health/readiness, old session fenced, worker active lease
completed or explicitly lost, fresh registration, no duplicate accepted jobs,
available GPU count and hardware/fault states. Actual PostgreSQL/CNPG,
Kubernetes/Helm, engine and physical GPU validation remain mandatory.

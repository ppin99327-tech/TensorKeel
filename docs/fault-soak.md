# 128 logical slots, joint fault and extended CPU/HTTP soak

Run locally in a private disposable checkout:

```sh
python3 benchmark_fault_soak.py --rounds 6 --min-seconds 60 --output soak.json
# Extended acceptance: real workload for at least ten minutes
python3 benchmark_fault_soak.py --rounds 6 --min-seconds 600 --max-seconds 900 --max-rounds 2048 --output soak.json
```

Both the required minimum number of completed rounds (6 by default in the examples)
and minimum verified workload duration (0–600 seconds) must be satisfied. Time is
measured with the monotonic clock, from registration completion to the last
fully verified round, excluding setup and final ledger reconciliation. If either
minimum is not met, the harness executes another complete round. It never sleeps
simply to inflate duration. The independent maximum round count defaults to 2048
(and cannot exceed 2048), and the deadline defaults to 900 seconds (must exceed
the requested minimum, and cannot exceed 1800). The deadline covers setup, workload
and final reconciliation; each HTTP request is bounded by the remaining budget
and 30 seconds. Use an independent CI process/job timeout for pathological hangs
during process initialization or cleanup. Round or deadline exhaustion fails the
harness, writes partial verified-round metrics and error details (when
`--output` is supplied), and exits nonzero. Hitting a guard is not a pass.
The former 64-round cap caused false termination on fast machines; the test now
continues valid work past that threshold instead of delaying artificially.
In-memory job IDs, verified latency samples, and phase records are bounded by
the maximum rounds (at most 262,144 IDs and latency samples each).

The harness runs real loopback HTTP through three logical Hub instances sharing
the SQLite test ledger (or explicitly disposable PostgreSQL via
`--real-pg --confirm-disposable-pg` and `GPU_FABRIC_TEST_PG_DSN`).
There are 128 logical slots, 16 simulated GPU hosts and heterogeneous synthetic
GPU identity/telemetry only. Work computes real deterministic CPU matrix results.

Rounds 3 and 5 retain the original compound fault baseline: a memory/node fault,
overlapping power failure, disjoint rack network event and isolated GPU ECC
event, all submitted using the dedicated hardware observer API and exact event
replay. Starting at round 19, these compound faults recur every 16 rounds
(alternating the two fixture target groups); the union is 49 quarantined slots
per fault round. One Hub is stopped only in round 3 and only the surviving two
handle all subsequent requests. The harness rejects completion from each old
fenced lease, verifies only pure deterministic work retries once on healthy
slots, checks that clearing just one overlapping incident cannot allow recovery,
verifies stale sessions cannot claim, and requires explicit event clearance and
fresh sessions before all slots return. Each successful job and replay has exact
same receipt ID, correct CPU result and expected attempts; the other tenant
cannot read it. The final independent worker completion counts must equal the
complete set of accepted jobs.

Metrics are scoped to fully verified rounds. Verified jobs per second is the
number of these jobs divided by the measured workload interval, including
fault/retry/recovery work. P95 client latency uses the nearest-rank quantile over
one sample per job, from its first submission request to completion result,
idempotency replay and cross-tenant denial verification; it is not inference
kernel latency. Fault recovery time is measured from immediately before the
first injected observer request until a verified all-128-ready summary after
incident clearance and fresh registration. Fault retry result verification time
instead stops after all retry results, attempts, replays and tenant denials were
verified. Both are local logical test measurements, not physical hardware MTTR.
The output also distinguishes partial evidence from successful final ledger
reconciliation.

This is stronger than a short happy-path benchmark but is not 24/7 soak,
multi-physical-node failure, network fault injection, actual GPUs or production
throughput/safety measurement. Fault events and operator physical-inspection
attestations are test fixtures; actual HTTP, database operations, CPU arithmetic,
in-process server closure and access controls are real.

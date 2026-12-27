# PostgreSQL connection and logical CNPG failover acceptance

The 0.42.2 private CI reported successful CNPG primary and write-Service promotion,
then an application receipt GET timed out after 5 seconds. Both surviving Hub
Pods were unready at cleanup. This was not proof of database data loss, but
neither was it successful application recovery. A transient ready response
does not prove continued service, and a Service change does not move existing
TCP connections to a new endpoint.

## Runtime change

- A readiness check cannot wait indefinitely behind a local Hub transaction:
  the local lock acquisition budget is 200 ms. It returns not ready on contention.
- PostgreSQL readiness closes any idle previous connection and opens a fresh
  read-write-target connection (3-second libpq connect timeout per host).
  It uses a nonblocking advisory transaction lock and reads the server role.
  The probe connection is closed at the end; an active transaction cannot be
  discarded by a separate probe. Readiness does not write application rows.
- Application connections retain 5-second connect timeout, exact existing
  connection-lifetime bounds, UTF-8 validation, read/write transaction guard,
  advisory transaction serialization and synchronous_commit. Linux libpq
  uses TCP keepalive idle 5 s / interval 2 s / count 3, TCP_USER_TIMEOUT 10 s.
  macOS/FreeBSD use supported keepalive settings, other platforms only enable
  keepalives. On Unix-domain database connections TCP controls don't apply.
  These network controls are not an application/SQL total wall-clock guarantee:
  server-side statement timeout, lock wait, DNS and multi-host connection
  attempts have separate time budgets. No transaction is blindly retried;
  an ambiguous commit still requires client idempotency-key reconciliation.
- Probe SQL has 1 s lock / 3 s statement budgets and never queues for the
  scheduler advisory lock. It is **not** a synchronous replication quorum
  proof; only a newly acknowledged write demonstrates write availability.
- Conservative production recommendation: default to no idle reuse until
  exact site acceptance. Explicit reuse is allowed and must be tested.

## Real local checks (no GPU)

Disposable actual PostgreSQL 17.12 (Debian amd64) and exact locked psycopg
3.3.11 binary wheel ran 14/14 connection/lifecycle tests and 2/2 real extended
integration tests. Tests verify actual kernel TCP_USER_TIMEOUT and TCP_KEEPIDLE,
real advisory lock contention, fresh connection after probe, process-local
lock timeout, stale backend termination and no automatic replay. The 5/5
loopback HTTP fixture tests reproduce the 5-second one-shot timeout and
preserve strict receipt checks after a transient 503. The HTTP fixture
does not establish actual Kubernetes failover.

## Required repeated hosted acceptance

Only on a disposable, named Kind cluster. Explicitly approved image, no GPU,
no production credentials or infrastructure. Build locally for each isolated
job with the reviewed Alpine digest:

```sh
docker build --platform linux/amd64 -f Dockerfile.pg-only \
  --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 \
  -t gpu-fabric:ha-ci .
```

Run three independent hosted jobs, requiring all three results: round 1
without connection reuse, rounds 2 and 3 with 30-second reuse. Each job
creates and owns a fresh three-node Kind cluster, runs actual CNPG primary
node stop, promotion, database write-Service switch, Hub and committed receipt
recovery, new acknowledged compute while the failed node remains stopped,
old-node/quorum restoration, and independent Hub deletion/UID replacement.
Do not stop the control-plane node. No job is skipped if the primary initially
lands there: the setup explicitly schedules primary on a disposable worker.

```sh
kind create cluster --name gf-ha-ci --config ci_kind_ha.yaml \
  --image kindest/node:v1.34.3@sha256:08497ee19eace7b4b5348db5c6a1591d7752b164530a36f855cb0f2bdcbadd48 --wait 180s
kind load docker-image gpu-fabric:ha-ci --name gf-ha-ci
GF_CNPG_ROUND_ID=1 GF_CNPG_REUSE_SECONDS=0 bash ci_cnpg_ha.sh
# Always clean owned disposable cluster; repeat independently with 2/30, 3/30.
```

Or, after the image build and without creating a cluster first, use
`GF_CONFIRM_DISPOSABLE_CNPG_ROUNDS=1 bash ci_cnpg_repeated.sh` on a dedicated
local/CI host; allow at least 25 minutes (worst-case failure deadlines may
require more). The wrapper refuses to adopt a pre-existing named cluster.
The result per round is `$RUNNER_TEMP/gf-cnpg-result-round-N.json` and all
three must pass. No test mutates physical nodes or real production GPU.

The test records monotonic time to node NotReady, automatic promotion,
writable EndpointSlice, first ready response, committed receipts, new degraded
key's acknowledged result, three-instance sync restoration and replacement Hub.
The degraded RTO limit defaults to 180 seconds measured from fault initiation;
the 60 s committed-receipt recovery deadline is shared across all prior
receipts, not multiplied by receipt count. HTTP timeouts/connection failures
and 502/503/504 may be polled using the exact prior payload and key; missing,
wrong, pending/regressed committed jobs, changed IDs, other status errors
and permanent unavailability fail, never count as passing. Elapsed downtime
and retries appear in evidence. The failed logical node must remain stopped
through the degraded job and replay.

These checks exercise real CNPG/Kubernetes Pods and database/service
connectivity, but all Kind nodes in a job share one physical runner. They
do not certify physical-node/network/rack/region failure, arbitrary
TCP-blackhole duration, live GPU recovery or production SLA.

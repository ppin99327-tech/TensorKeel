# Actual PostgreSQL validation (0.21)

The first test of v0.20 against a real PostgreSQL server exposed an ambiguous
`value` column in the fair virtual-time upsert. SQLite did not expose it.
The update now qualifies the existing column as `vt.value`; the PG adapter
translates the exact static `MAX(vt.value,excluded.value)` expression to
`GREATEST(vt.value,excluded.value)`. Both backends keep the monotonic value.

## Recorded evidence, 2026-12-26
PostgreSQL 17.12 (official Debian server and client packages extracted into a
private cloud test workspace), psycopg 3.3.11 binary wheel. Real local loopback
TCP, password authentication; no public database listener or paid resource.
All recorded results below refer to the isolated local PostgreSQL server. Raw historical logs are not included in the source-only preview.

- `test-real-pg-v021.txt`: all three true database integration tests passed.
- `test-results-v021.txt`: 143 tests passed, no skips (real PG DSN supplied).
- `bench-128-real-pg.json`: three HTTP Hubs, 128 synthetic worker slots,
  four rounds of 128 CPU reference jobs, 512 correct results, all 128 workers
  covered, duplicate submissions and completion receipts verified; one Hub
  stopped at an in-flight lease boundary. Real PostgreSQL primary, not GPUs.
- `bench-pg-primary-failover.json`: two real PostgreSQL processes, confirmed
  synchronous streaming standby. Stop the disposable primary using immediate
  mode, then explicitly promote standby. Three Hub instances reconnect from
  stale sessions to the read-write server. Completed receipt preserved,
  in-flight lease continued and completed, duplicate submission/finish
  accepted idempotently. No automatic PG failover; post-promotion single
  primary is degraded. Both DB processes were on the same cloud computer.

## Reproduce safely
Only use a disposable database under your control. Test schemas are isolated
and dropped by exact generated name after tests. **Do not point the environment
variable at a production database**; tests intentionally terminate their own
idle backend and create test schemas.

Install a reviewed PostgreSQL server/client and `requirements-ha.txt`, set
`GPU_FABRIC_TEST_PG_DSN` privately with the credentials to that disposable
instance, and run:

```sh
python3 -m unittest discover -s tests -v
python3 benchmark_sustained.py --real-pg --confirm-disposable-pg
python3 pg_failover_lab.py --pg-bin /path/to/postgresql/bin --confirm-local-disposable
```

The failover lab creates a new private temporary directory and fresh cluster
processes bound to loopback, stops the test primary, promotes the test standby,
then cleans up the new local test data. It never connects to a production DSN.
Actual independent-rack/network/power fault domains, automated CNPG failover,
quorum after a second failure, TLS across database nodes, PITR, S3/NFS and real
GPU/Kubernetes workloads still require a separate authorized environment.

Official resources: [PostgreSQL Debian packages](https://www.postgresql.org/download/linux/debian/).

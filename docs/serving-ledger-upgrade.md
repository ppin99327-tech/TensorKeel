# Serving ledger offline migration (versioned data-v1)

This addresses the separate serving quota, durable receipt, key digest, audit,
managed replica gate, plan generation and advisory KV locality database. It is
not the static CPU/GPU task Hub ledger. The operator tool requires a dedicated
UTF-8 PostgreSQL database, exact current reviewed serving DDL and **identical
policy configuration**. Supported server pairs are PostgreSQL 17→17, 17→18,
18→18; only 17→18 has this new cross-major lab evidence. Unknown DDL, changed
policy, arbitrary schema evolution, or older app versions that do not match
this schema are refused, not guessed. The guarded runtime code must be deployed
before using the tool. Older binaries don't know this guard and must be
independently stopped and externally fenced.

## Preconditions
- Keep all ingress, application processes, controllers and engines stopped or
  independently write-fenced. Use managed gate tooling to stop all reviewed
  replicas before staging; all configured serving endpoints must have managed
  gates, and gate identity must match the reviewed config. No pending, running,
  uncertain requests or unreconciled apply intents are accepted. Do not discard
  uncertain consumption to get past the gate; reconcile with independent proof.
- Protect an existing independent recovery backup, source/target private
  infrastructure, and verified source and target database role credentials.
  Source management connection must stay available for checking the guard;
  production runtime connections to source remain externally fenced. No network,
  credentials, controller, engine or physical GPU changes are made by this tool.
- Source/target DSNs via `TK_SERVING_SOURCE_DSN` and `TK_SERVING_TARGET_DSN`
  only; explicit host, port, database name, user, SSL mode and password/passfile.
  Distinct target database name, clean operator environment and production
  TLS verify-full expected. Use the reviewed private serving configuration
  (exact config passed to Ledger). Protect the HMAC key (0600, 32–64 bytes)
  and archive (0600); this snapshot is authenticated, not encrypted. It contains
  sensitive usage/charge metadata, key digests and policy/plan/audit history.
  Never publish it or expose it to tenant uploads.

## Commands
```sh
python3 serving_ledger_upgrade.py stage --archive /private/serving-snapshot.json \
  --key-file /private/hmac --config /reviewed/serving.json --confirm-offline
python3 serving_ledger_upgrade.py verify --archive /private/serving-snapshot.json \
  --key-file /private/hmac --config /reviewed/serving.json
python3 serving_ledger_upgrade.py restore --archive /private/serving-snapshot.json \
  --key-file /private/hmac --config /reviewed/serving.json --confirm-offline
```

Stage acquires the same database advisory lock as serving transactions, checks
the reviewed schema/policy/gate/drain state, writes the authenticated snapshot,
then marks the source guard. If the source guard did not commit, the archive
alone cannot activate anything. Restore checks source identity, guard, full
snapshot and drain under the same lock, creates reviewed **static DDL** on a
fresh empty target and durably guards it before inserting any data. Injected
restore failure leaves target blocked, no overwrite or destructive cleanup.
No arbitrary SQL from the archive is executed. 64 MiB / 100,000-row cap is
intentional; larger ledgers need a separate audited bulk migration process.

Validate independent source runtime fencing and actual isolated target and
engine/controller identities. Either promote, or abort **before** promotion:

```sh
python3 serving_ledger_upgrade.py promote --archive /private/serving-snapshot.json \
  --key-file /private/hmac --config /reviewed/serving.json --confirm-offline
# OR
python3 serving_ledger_upgrade.py abort --archive /private/serving-snapshot.json \
  --key-file /private/hmac --config /reviewed/serving.json --confirm-offline
```

Promotion atomically persists an irreversible source cutover marker bound to
one target **before** unguarding that target. A second staged restore of the
same archive cannot activate. If the source or target commit outcome is
ambiguous, hold both, investigate actual guard states with a DBA, do not retry
or unguard automatically. All managed gates stay inactive and require fresh
normal reviewed activation. Old gate receipt replays retain historical
acknowledgments but cannot reopen actual admission. All receipt charges,
idempotency, keys (including revocations), plan generations, audit and gate
fences survive; advisory cache hints are discarded, not claimed as actual
cache migration. Rotate external credentials per operator plan.

Abort first permanently marks pending/failed target aborted, then releases
source guard; it is refused after activation/cutover. Source restart and
credential reversal are separate operator actions, never automated. Any
interruption before source release keeps it guarded. A pre-guard orphan archive
or unknown/incomplete staging target requires separate DBA review, not
automatic deletion. After activation/commit, do not copy old state back; that
can lose charges or duplicate dispatch. Use a separately reviewed recovery.

## Real local verification
`tests/test_serving_ledger_upgrade.py` runs actual fresh loopback PostgreSQL
17 and 18 databases when both `TK_SERVING_TEST_PG17` and
`TK_SERVING_TEST_PG18` are set to explicitly disposable administrative DSNs.
Both must use separate loopback ports, administration database `postgres`,
actual PG17/PG18 server versions, and the same explicit host/port/user/dbname,
`sslmode` and password/passfile fields required by the production guard.
For locally initialized trust-only disposable fixtures, for example:
```sh
export TK_SERVING_TEST_PG17='postgresql://gf_ci@127.0.0.1:56817/postgres?sslmode=disable&password=fixture'
export TK_SERVING_TEST_PG18='postgresql://gf_ci@127.0.0.1:56818/postgres?sslmode=disable&password=fixture'
```
The dummy password and disabled TLS are **only** for these isolated loopback
trust-authentication fixtures; never use them for production. Omitting explicit
password/SSL mode fails closed even on trust-auth servers.
It invokes the real CLI and only creates/drops uniquely named fixtures. No
production, physical disaster recovery, real model engine, GPU or older
unreviewed schema claims are implied. Without two disposable instances, the
real migration test is skipped rather than reported as a pass.

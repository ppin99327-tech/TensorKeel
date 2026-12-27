# Disaster recovery and result integrity (0.18)

## Scope and prerequisites
This is a SQLite/local POSIX recovery exercise, not a PostgreSQL or Kubernetes
disaster-recovery certification. Use a protected local directory and trusted
archive, dedicated database and object store, restrictive filesystem permissions,
and independent replicated backups. No untrusted archive handling or cross-site
fencing automation is claimed. The database snapshot may be older than the source;
RPO/RTO must be measured on the deployment and data volumes. No transparent GPU
memory checkpoint or task replay is implemented.

### Capture and verify
```sh
python3 disaster.py backup --source /path/hub.sqlite --target /backups/new-snapshot --config config.json
python3 disaster.py verify --source /backups/new-snapshot
```
For inline results omit `--config`. Store identity must match on recovery;
physical destination may differ. Online SQLite backup uses SQLite's snapshot API
including committed WAL state. The manifest is published last only after the
database and each immutable result object have been synced. A missing manifest,
invalid schema/ID/timestamps, duplicate JSON key, unexpected SQLite sidecar,
wrong object association, symlink or failed checksum prevents recovery.
Store the archive on another failure domain and protect it against tampering;
these are SHA-256 checksums, **not** authenticated backups. Partial backup
directories must not be reused. Concurrent storage cleanup is NOT supported.
Retain objects referenced by every current ledger and every retained backup.

### Restore, fence and promote
1. Stop new admissions. Isolate the old site's Hubs, workers, network paths, and
   any shared writable state; recover only to a new database path and separate
   target storage. Ensure the primary cannot become active after failover.
2. Verify archive and mapping. No existing target database, symlink or stale
   WAL/journal sidecars may be present. Use canonical local paths, same directory
   filesystem for staging and target, and default exclusive Hub lock mode.
3. Run:
```sh
python3 disaster.py restore --source /backups/new-snapshot --target /dr/new.sqlite --config dr-config.json
# Review backup_id, loss report, and actual source-site fencing before the next step.
python3 disaster.py promote --target /dr/new.sqlite --backup-id <exact-restore-id> --confirm-source-fenced
```
Only a fully copied, checksum-verified, transactionally fenced and synced ledger
is published via an exclusive hard link. A local process-death regression tests
the instant before and after publication. An interrupted staging file is not an
active database; do not start Hub on a hidden staging file. Restarting against an
existing guarded target is rejected until explicit promotion. Promotion requires
an operator attestation; it cannot independently verify power or network fencing.
Do not remove the lock file while a process may hold it. A power-cut or filesystem
failure is not equivalent to local process termination; test the actual platform.
An object write may remain after failed restore, but no unguarded target is exposed.

Queued/running jobs become lost/unknown (no automatic replay); completed results
and idempotency records remain. Sessions, lease state and live GPU/KV telemetry
are reset; previously quarantined devices stay quarantined. Reconcile lost
requests against external systems; fault clearance/re-registration follows the
normal operator process. For post-promotion rollback fence the new site and
perform a fresh verified recovery; do not start the prior primary independently.

### Storage lifecycle audit (no deletion)
```sh
python3 disaster.py audit --source /path/hub.sqlite --config config.json \
    --confirm-all-stopped-and-dedicated-store --grace-seconds 86400
```
Stop all Hubs, writers and backup readers first, confirm the POSIX store is
dedicated to the ledger, and use the normal exclusive lock. The report separates
verified, missing, corrupt, unreferenced recent/older-than-grace, and unrecognized
files. It never deletes, moves, or overwrites objects. Unreferenced is relative
to ONE ledger, not a global retention check or permission to delete. Orphan
staging objects and expired references can accumulate; use the report for
capacity planning and a separately reviewed lifecycle procedure. S3 audit,
bucket versioning/object lock, backup retention policy, remote replication,
actual storage failure and atomic restore of PostgreSQL remain unverified.

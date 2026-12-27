# PostgreSQL 17 → 18 offline logical upgrade

This is an explicitly reviewed migration of a **dedicated Hub schema-v1** database,
not online pg_upgrade, arbitrary schema evolution, cross-major replication,
automatic physical fencing, field recovery SLA, or a migration of the separate
serving quota/gate/audit database. A serving ledger needs its own backup and recovery
plan. The source and target need independent database identities and result
storage roots as in [logical recovery](pg-logical-recovery.md). No downgrade or
automatic activation is supported. PostgreSQL documents that pg_dump archives
can generally be loaded into newer major versions; see
[PostgreSQL 18 pg_dump](https://www.postgresql.org/docs/18/app-pgdump.html).

1. Stop ingress, drain queued/running jobs, stop all Hubs/workers and take
   independently protected backups. Use the reviewed PG17 client pair and trusted
   private source DSN/backup HMAC key per existing recovery procedure. Backup with
   the source result-storage config.
2. Verify the signed archive and provision a new isolated UTF8 PostgreSQL 18
   target database/role/private target storage. Run restore explicitly:
   ```sh
   python3 pg_disaster.py restore --archive /private/backup --key-file /private/hmac \
     --pg-bin-dir /reviewed/pg17/bin --config /private/target-config.json --target-major 18
   ```
   Without --target-major, restore remains same-major only. Only the reviewed
   17→18 pair is accepted. The target guard is durable before data copy. Any
   restore failure leaves the target fenced; inspect it rather than retrying
   against a partially-created database. The target refuses to start.
3. If staging/validation fails, **before promotion**, keep the target isolated
   and mark it permanently aborted (the tool does not delete the database or
   modify the source):
   ```sh
   python3 pg_disaster.py abort --archive /private/backup --key-file /private/hmac \
     --pg-bin-dir /reviewed/pg17/bin --target-major 18 --confirm-target-stopped
   ```
   A guarded but partially-restored target remains inaccessible. Verify source
   integrity, no target activation, preserved external result objects and the
   operator's own network/credential fencing before resuming source. The tool
   does not automatically reverse credentials or restart the source.
4. If validated, fence source writes independently (separate DBA/network control),
   rotate runtime credentials and retain the operator evidence file as in
   existing recovery procedure. Promote explicitly with same target-major:
   ```sh
   python3 pg_disaster.py promote --archive /private/backup --key-file /private/hmac \
     --pg-bin-dir /reviewed/pg17/bin --config /private/target-config.json \
     --target-major 18 --fencing-evidence /private/fencing.json
   ```
   Target major is included in the pending ledger metadata and checked at
   promotion. Post-promotion abort is rejected. Never restart the old cluster
   or blindly restore an old archive after new writes; perform a separately
   approved data reconciliation/recovery plan.

## Compatibility and real test

PostgreSQL 18 adds NOT NULL rows to pg_constraint. Existing catalog checking
rejected those, even though the column nullability matched. The migration
permits only validated, singleton NOT NULL rows matching the already audited
static schema, while retaining exact table/type/column/nullability/PK/unique
guards and refusing unexpected constraints. No archive DDL is executed.

Run `pg_major_upgrade_lab.py --pg17-bin-dir /reviewed/pg17/bin
--confirm-disposable-loopback-clusters` with the two private loopback administrative
DSNs in GF_PG17_ADMIN_DSN and GF_PG18_ADMIN_DSN. It creates new disposable
non-superuser databases/roles, uses two exact independent server versions,
invokes the actual backup/verify/restore/abort/promote CLI, separately injects
restore-tool failure after durable guard, tests source DB connection denial,
pre/post-promotion rollback behavior, old session fencing, existing immutable
POSIX object result and idempotent receipt preservation, and new PG18 work.
It cleans only created fixture databases/roles. No real customer data.

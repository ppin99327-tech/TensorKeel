# 0.14 → 0.15 offline development handoff

SQLite only, same development policy and same immutable result storage. No downgrade after promotion or live schema upgrade. PostgreSQL and changed/signed policies require a separate tested migration; do not use this procedure for them.

1. Stop admissions and drain all queued and running jobs. Stop all Hubs and Workers. Ensure independent storage backup and review a verified `disaster.py backup` including result objects as applicable.
2. Keep the old source database and the original source code intact. On local POSIX storage, run:
```sh
python3 upgrade.py stage --source old.db --target next.db --confirm-all-stopped
```
The staged copy receives schema marker 1 and a guard, clears worker sessions and stale telemetry, keeps completed results, idempotency, quarantine and incident history, and fences the source. Both databases refuse startup before promotion. Source/target guards are unsplit by the operator, not proof of server fencing.
3. Run validation and inspect the reported ID. Either promote the target or abort before promotion:
```sh
python3 upgrade.py promote --source old.db --target next.db --upgrade-id ID --confirm-all-stopped
# OR:
python3 upgrade.py abort --source old.db --target next.db --upgrade-id ID --confirm-all-stopped
```
Abort leaves the target fenced. Promotion leaves the source fenced. Do not repoint any process to the old database after promotion. New sessions must register; quarantined workers remain quarantined. Preserve rollback backups and receipts. After promotion, rollback requires a separately planned recovery that accounts for committed work; blindly restoring old state can duplicate jobs. Tool cannot independently verify process shutdown, shared storage health or source/target placement. If process interruption occurs during staging, inspect both guard states and logs offline; do not activate a partially created file.

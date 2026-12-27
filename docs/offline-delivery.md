# Offline delivery and stopped binary rollback rehearsal

Use a trusted local Python 3.12+ / POSIX checkout. Do not run source received from an unknown party merely because its self-contained checksums pass; checksums do not authenticate a publisher. No network package installation, no cloud environment, no registry or GPU rental is needed for the CPU workflow. All Hub/Worker processes use loopback, temporary SQLite ledger, generated short-lived credentials and checked example CPU configuration. No real ledger or user credentials are accessed.

```sh
# Is the local tooling/device environment present? Presence is not capability validation.
python3 delivery.py diagnose
# One command: source closure checks + disposable baseline/candidate/rollback process stages.
python3 delivery.py cpu-check
# Actual distinct local source checkouts with an operator-trusted prior release.
python3 delivery.py cpu-check --baseline /path/to/prior-source --confirm-trusted-baseline
# Verify and install an explicitly trusted source ZIP into a new empty destination.
python3 delivery.py cpu-install --archive /path/to/release.zip --destination /new/private/directory --confirm-trusted-release
```

The install command snapshots and verifies the ZIP checksums and coverage before execution, never replaces an existing destination, and emits `acceptance.json` only after CPU checks complete. The new directory contains the unpacked source release; not a daemon installer. The CPU drill starts independent Hub and Worker processes in three stages while retaining one **disposable** ledger, verifies earlier completed jobs and idempotency across each stop/start, and commits a new job after rollback. Without a prior checkout it is a same-build restart rehearsal, not a version comparison. Previous and candidate must share the example policy; the Hub's existing schema/config guards reject incompatible ledgers. The drill does not migrate production data, provide a rolling upgrade, or authorize restoring an old database. See `upgrade.md`, `worker-rollout.md`, `disaster-recovery.md` and the separate PostgreSQL guides for production planning and fencing.

For GPU delivery first follow `gpu-image-delivery.md` to create a verified local context using an operator-approved immutable base and dependencies. Then:

```sh
python3 delivery.py gpu-check --context /local/reviewed-context --config /local/reviewed-inventory.json --target-slots 128 --confirm-operator-reviewed
```

This verifies context hashes against the installed trusted source, rejects simulation-only or CPU-only inventories, and runs the existing enterprise configuration review. It reports local engine/tool/device-node presence without connecting to any engine. It exits 2 intentionally because offline inspection **cannot** be GPU installation or acceptance proof. Existing `gpu_image_lab.py` is the separate explicitly authorized local build/scan workflow, requiring a disposable local engine, preloaded reviewed image, exact verified dependencies, pinned scanners and recent advisory DB, with no registry publication. A real NVIDIA hardware test and Kubernetes/PostgreSQL/DR/recovery acceptance remain required even if configuration and image scan pass.

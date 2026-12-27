# Disposable local enterprise integration rehearsal

Run at the repository root with Python and local loopback access:

```sh
python enterprise_acceptance.py --scales 1 2 8 16 32 64 128
python -m unittest discover -s tests -p 'test_enterprise_acceptance.py' -v
```

For each scale, the harness creates a temporary SQLite database and POSIX result store. It launches two real independent local Hub processes on random loopback ports, uses unique in-memory fixture credentials, and sends actual authenticated HTTP requests. It registers simulated dedicated whole-GPU slots with four heterogeneous model/memory fixtures (A100, H100, L40S and L4). Worker requests are sent by an HTTP protocol driver and the actual CPUBackend computes a tiny reference matrix. It does not launch GPU Worker processes or call NVIDIA drivers. No remote endpoint, existing database, physical GPU, cloud account, or cluster is used. All disposable processes and files are cleaned up.

It exercises durable idempotency across processes, unique lease assignment, unauthorized observer and fault-clear rejection, GPU ECC and host-memory fault events, overlapping power warnings and simulated loss, additional node-unreachable and independent GPU incidents at larger scales, correlated-fault quarantine unions, fencing stale completion receipts, duplicate valid receipts, and retry of explicitly deterministic matrix jobs. One actual disposable Hub process is terminated; the other serves the durable ledger. Before clearing incidents, surviving slots perform retried jobs when available. With 1 or 2 slots there is no surviving fixture device, so retry awaits clear/verified recovery and fresh registration. The harness verifies denied recovery while faults remain open, rejects stale Worker sessions, verifies per-tenant result isolation, and starts a fresh Hub process that reads all durable POSIX results. Exit is nonzero on any assertion failure.

The recorded `docs/evidence/enterprise-local-rehearsal.json` is a local run, not a hardware acceptance certificate: 7/7 representative scales; 251 unique initial leases, CPU reference results and cross-tenant result denials; 45 fenced stale receipts and recovered sessions, of which 42 deterministic retries took place on surviving fixture capacity. All 251 results remained readable through a restarted gateway process.

Not proven: physical GPU/device fault handling, actual ECC/DIMM/PSU telemetry or failure injection, CUDA or model inference performance, GPU worker runtime, 128 physical GPU cluster behavior, CNPG/PostgreSQL HA, Kubernetes, real networking failures, throughput SLA or measured RTO/RPO. Local timing is elapsed rehearsal runtime only. A production recovery exercise must use separate approved procedures. The harness never operates against an externally supplied URL or database.

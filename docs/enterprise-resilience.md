# Fault-domain rehearsal and maintenance planning

`enterprise_resilience.py` is an offline, standard-library-only planner for dedicated whole-GPU Workers. It consumes an explicit operator inventory snapshot, not the configuration's potentially ambiguous `physical_id: auto` or GPU allowlists. Supply one record per real physical GPU UUID (or clearly hypothetical IDs for demonstrations), containing its profile, trust domain, node, rack, power domain, network domain, site and reported state. Missing topology labels are rejected: guessing them can overestimate redundancy. One workload occupies one GPU, and its restartability must be attested.

The planner computes the union of all selected domain failures, excludes draining/offline devices, preserves workloads already placed on surviving devices, and allocates compatible free slots deterministically. It never crosses a profile or trust domain, double-counts overlapping fault domains, or consumes the configured minimum free-slot reserve. `min_ready` denotes total required ready devices; `min_free` denotes required ready, idle devices after proposed workload recoveries. Reservations are group-specific scenario floors, not live Hub admission controls. A non-restartable workload on a failed/maintenance device blocks a passing rehearsal. Scenarios are independent, not sequential. At 136 GPUs in 17 eight-GPU nodes, a single-node failure can leave 128 ready GPUs, but two lost nodes leave only 120. Actual rack/power/network topology may require more.

Example (synthetic topology, no infrastructure or credentials required):

```sh
python enterprise_resilience.py deploy/resilience-inventory.example.json rehearse deploy/resilience-scenarios.example.json
DIGEST=$(python enterprise_resilience.py deploy/resilience-inventory.example.json digest)
python enterprise_resilience.py deploy/resilience-inventory.example.json maintenance deploy/resilience-maintenance.example.json --operator local-example --snapshot-sha256 "$DIGEST" --acknowledge-planning-only
```

The maintenance command requires an operator acknowledgement and matching inventory digest. The output is a read-only assessment/runbook with proposed checkpoint-stop-restart actions and blockers, not authenticated approval or executable cluster commands. It always reports zero live changes. A real maintenance owner must reconcile fresh state, validate checkpoints, use approved cluster management controls, establish rollback conditions, and verify the restored workload before allowing scheduling again. Do not apply stale plans. The exit code is 0 only for a passing modeled rehearsal/considerable plan, 2 for unmet conditions or invalid input.

Limitations: no CUDA process migration, live workload evacuation, fencing, actual hardware sensor ingestion, live capacity reservation, multi-GPU gang placement, transparent VRAM/KV sharing, SLA/RTO/RPO measurement, or physical fault injection. Existing Hub fault handlers, monitoring, and platform disaster recovery tools remain separate. These tests verify model behavior on synthetic topology, not production GPU failover. Engineering verification on real hardware and clusters is still required.

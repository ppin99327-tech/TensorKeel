# Guarded single-Worker rollout (0.30)

Private engineering preview; no live commercial deployment permission. This is a logical application-service slot, not a hardware GPU slice.

## Boundaries

- Upgrade **all Hub replicas** to 0.30 and verify their exact runtime images/versions first. Do not use these APIs on mixed 0.29/0.30 Hub clusters: old Hubs do not implement the rollout guard or no-replay override. 0.30 reuses the schema-v1 ledger and existing operations event table, but rolling back Hub code while any guarded rollout is open is forbidden.
- Only same reviewed development policy, compatible worker protocol/model/data, same slot and physical device; changing commercial image approvals, configuration, model, policy, database schema, worker membership, or device topology requires a separate coordinated change/review. The planner and API refuse commercial mode; do not bypass existing review gate.
- One cluster-wide rollout at a time. Begin transaction checks expected old session, target status and at least N other healthy idle workers of same backend/profile/trust domain with available logical capacity >= target configured batch bytes. The check is point-in-time, not a capacity/SLA reservation or proof of physical health; use measured traffic, headroom and failure domains, monitor continuously. Emergency faults may reduce capacity after the check. Never prevent necessary safety drains.
- The guard is stored durably in existing `ops_events`, and its maintenance flag in the existing ledger. It uses exact begin/end receipts, not timestamp ordering. It prevents manual ordinary resume while active. The reviewed begin/complete API is idempotent by supplied rollout UUID and exact body. Credentials remain operator-only; status reveals session hashes, never raw sessions. A begin or completion receipt describes that call, not necessarily current state; always read status before next action.
- A worker with an active lease completes it while drained; all new claims blocked. On timeout/fault during a guarded rollout, unknown work is marked lost, including pure matmul which otherwise could be eligible for configured deterministic replay. The old session is revoked; it cannot register again. This cannot stop a physical process by itself; the operator must verify old Pod/process termination and exclusive whole-device allocation.
- The tool does not mutate Kubernetes itself, discover/fence physical devices, or check registry signatures. Verify exact image digest, review, provenance, Pod UID and imageID out of band. Never use force deletion as normal upgrade; wait for graceful shutdown and actual confirmed lease outcome.

## 1. Generate only one image change

Take a backup and preserve current factual Helm release values (not an unreviewed offline guess). Review the full target values from the same source/compatible inventory, change only Worker OCI image digests. The operator plan helper creates a stage for one specified worker, and the exact original stage as backout, refusing unexpected changes, mutable tags, multi-replica/non-Recreate deployments, image policy/config changes, resource membership changes or other resources (including Hub/config). Use a new output filename each time.

```sh
python3 deploy/worker_rollout.py --current current.json --target reviewed-target.json \
  --worker worker-a --stage stage-a.json --rollback rollback-a.json
```

It is read-only with respect to cluster; generated files contain no newly created credentials. Record SHA256s from output and compare with actual release values/cluster state before applying. The test harness has an internal opt-in for local disposable CPU image tags; normal CLI requires immutable `@sha256:` references.

## 2. Begin / wait

Use authenticated private HTTPS Hub origin and CA. Inject the operator token securely into environment `GPU_FABRIC_ROLLOUT_TOKEN`, never in command-line args or log. If performing a local isolated CPU lab only, loopback HTTP is supported. Use the state and exact session hash from status.

```sh
python3 rolloutctl.py status --hub "$GF_HUB" --ca-file "$GF_CA"
```

Store private JSON file `begin.json` with a newly generated UUID and actual hash, not placeholders:

```json
{
  "worker": "worker-a",
  "rollout_id": "<unique UUID>",
  "expected_session": "<old session sha256 from status>",
  "minimum_remaining": 1,
  "reason": "<reviewed change ticket>"
}
```

```sh
python3 rolloutctl.py begin --hub "$GF_HUB" --ca-file "$GF_CA" --body begin.json
```

Observe active matching rollout, drained=true and capacity=0. Do not begin another rollout; concurrent begin on another Hub is transactionally refused. Wait until target worker state ready/idle, active_lease=false, and all in-flight tasks accounted for. Confirm workload continuity on other slots. If lease failed, old process cannot be proven stopped, or hardware is quarantined, stop/freeze and follow the separate reconciliation path below. Never mark unknown outcome succeeded.

## 3. Single Worker replacement

Under the same change ticket apply **only** the stage values (example, explicit namespace/context/release, no production default). The deployment has one replica and Recreate semantics, which avoids overlapping workloads for the same GPU slot under ordinary planned transitions. Verify manually from actual Pods and device telemetry; Kubernetes status alone does not establish physical isolation.

```sh
helm --kube-context "$GF_CONTEXT" -n "$GF_NAMESPACE" upgrade "$GF_RELEASE" \
  charts/gpu-fabric -f stage-a.json --atomic --wait --timeout 10m
```

Kubernetes readiness is not the same as Hub registration. Keep guard closed even after Helm reports success or atomic rollback. Verify old Pod UID disappeared/actual process stopped, no second claimant or stale device ownership; replacement Pod imageID is approved and same device physical UUID, new Hub worker session hash differs. Wait for `old_clean_departure=true`, `old_session_revoked=true`, drained new session state ready and inactive; continuous tasks on others and health must be separately checked. If new image is bad, Helm may report atomic rollback; verify actual restored prior image and a fresh healthy session, not merely the Helm history. If it did not rollback or no healthy registration, keep target drained, inspect, apply exact reviewed rollback stage if needed after verifying no conflicting cluster change. Do not resume blindly.

## 4. Resume after independently verified replacement

Use private JSON `complete.json`, matching worker and rollout UUID. Evidence reason should reference actual old process termination, Pod UID/imageID and new session; never invent checks.

```json
{
  "worker": "worker-a",
  "rollout_id": "<same UUID>",
  "new_session": "<fresh SHA256 from status>",
  "old_process_stopped": true,
  "accept_unknown_departure": false,
  "reason": "<reviewed evidence; verified old UID gone and approved replacement imageID>"
}
```

```sh
python3 rolloutctl.py complete --hub "$GF_HUB" --ca-file "$GF_CA" --body complete.json
```

Hub checks exact active rollout, durable prior clean departure, session revocation, new session digest, same physical ID, ready idle and positive capacity if resumed (including telemetry/health/compliance). It atomically records completion and clears maintenance. An ordinary maintenance resume cannot circumvent this. Confirm current status, resource capacity, fresh task success, no duplicate metering, and actual release values. Repeat stage generation from the now-verified current values for next worker.

If prior lease/old departure was ambiguous, keep target drained. Explicitly reconcile unknown work as lost, not replayed. Follow existing quarantine recovery only when hardware faults are cleared and actual old process stopped, revoke old credentials as required, start a healthy new session on same device. Only if an independently verified old-process stop and durable old-session revocation exist may an operator explicitly set `accept_unknown_departure=true` with a reconciled evidence reason; the audit retains that this was not a normal clean departure. If those conditions cannot be met, leave drain in place and escalate; no automatic override.

## Acceptance scope

Real Kubernetes fixture uses one private standard CPU runner, three Kind logical nodes, all three candidate Hubs, actual CNPG PostgreSQL and independent Worker pods. The fixture changes only one local Worker image at a time and deliberately selects a nonexistent local image with imagePullPolicy Never (no public pull). Fixture-level names and tags are not production deployment examples. New API does not prove GPU execution, N+1 hardware capacity, commercial clearance, physical isolation, production availability or zero data loss.

The successful private 0.30 run, 2026-12-26: 70/70 CPU reference jobs, 70/70 duplicate IDs, 249 logical units, no observed HTTP/transport retry in this fixture. Stage A 16.76s (10 ongoing jobs), deliberately rejected stage B and automatic Helm rollback 69.75s (54 ongoing jobs), successful stage B 7.79s (5 ongoing jobs). One previously active 448x448 CPU task completed during drain. Each stage observed the other Pod unchanged/ready-or-busy and target unavailable to scheduling until explicit resume. All three PG instances ready at end and all test nodes deleted. These timings are not production SLAs.

Historical lab evidence and exact fixture reconstruction are retained separately. The current source includes the rollout controller and safe operator workflow; do not run the historical lab against a real customer cluster.

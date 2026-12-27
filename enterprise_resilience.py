"""Offline whole-GPU capacity and evacuation rehearsal; never mutates a cluster."""
import argparse
import hashlib
import json
from collections import Counter, defaultdict

DOMAINS = ("node", "rack", "power_domain", "network_domain", "site")
STATES = ("ready", "offline", "draining")
MAX_SLOTS = 4096
MAX_SCENARIOS = 4096


def _name(value, label):
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise ValueError(f"invalid {label}")
    return value


def _integer(value, label, minimum=0):
    if type(value) is not int or not minimum <= value <= MAX_SLOTS:
        raise ValueError(f"invalid {label}")
    return value


def snapshot_digest(snapshot):
    """Bind recommendations to exact supplied inventory and workload revision."""
    return hashlib.sha256(json.dumps(snapshot, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def _group(item):
    return (_name(item.get("profile"), "profile"), _name(item.get("trust_domain"), "trust_domain"))


def validate(snapshot):
    _name(snapshot.get("revision"), "revision")
    slots = {}
    jobs = {}
    reservations = {}
    node_domains = {}
    for slot in snapshot["slots"]:
        sid = _name(slot.get("gpu_id"), "gpu_id")
        if sid in slots or len(slots) >= MAX_SLOTS:
            raise ValueError("duplicate gpu_id or inventory limit")
        _group(slot)
        if slot.get("state") not in STATES:
            raise ValueError("invalid state")
        labels = tuple(_name(slot.get(d), d) for d in DOMAINS)
        if labels[0] in node_domains and node_domains[labels[0]] != labels[1:]:
            raise ValueError("inconsistent node fault domains")
        node_domains[labels[0]] = labels[1:]
        slots[sid] = slot
    if not slots:
        raise ValueError("inventory required")
    occupied = set()
    for job in snapshot["workloads"]:
        jid = _name(job.get("id"), "workload id")
        sid = job.get("gpu_id")
        if jid in jobs or sid in occupied or sid not in slots:
            raise ValueError("duplicate workload, duplicate assignment or unknown slot")
        if _group(job) != _group(slots[sid]):
            raise ValueError("workload slot profile/trust mismatch")
        if type(job.get("restartable")) is not bool:
            raise ValueError("explicit restartable flag required")
        jobs[jid] = job
        occupied.add(sid)
    for reserve in snapshot["reservations"]:
        group = _group(reserve)
        if group in reservations:
            raise ValueError("duplicate reservation")
        reservations[group] = (_integer(reserve.get("min_free"), "min_free"),
                               _integer(reserve.get("min_ready"), "min_ready"))
    return slots, jobs, reservations


def _lost(slots, selectors):
    lost = set()
    seen = set()
    if not isinstance(selectors, list):
        raise ValueError("fault selectors must be a list")
    for selector in selectors:
        kind = selector.get("kind")
        if kind not in (*DOMAINS, "gpu_id"):
            raise ValueError("unknown fault kind")
        value = _name(selector.get("value"), "fault selector")
        if (kind, value) in seen:
            raise ValueError("duplicate fault selector")
        seen.add((kind, value))
        matches = {sid for sid, slot in slots.items() if slot[kind] == value}
        if not matches:
            raise ValueError(f"unknown fault selector: {kind}={value}")
        lost.update(matches)
    return lost


def _evaluate(slots, jobs, reservations, lost):
    usable = {sid for sid, slot in slots.items()
              if slot["state"] == "ready" and sid not in lost}
    staying = {job["gpu_id"] for job in jobs.values() if job["gpu_id"] in usable}
    free = defaultdict(list)
    for sid in usable - staying:
        free[_group(slots[sid])].append(sid)
    for ids in free.values():
        ids.sort()
    decisions, blocked = [], []
    # Exact placement for this model because slots and workloads have one exclusive
    # profile/trust group; avoid consuming reserved idle slots for optimistic recovery.
    for jid, job in sorted(jobs.items()):
        sid = job["gpu_id"]
        if sid in usable:
            continue
        group = _group(job)
        min_free, _ = reservations.get(group, (0, 0))
        if not job["restartable"]:
            blocked.append({"workload": jid, "source_gpu": sid, "reason": "not_restartable"})
        elif len(free[group]) <= min_free:
            blocked.append({"workload": jid, "source_gpu": sid, "reason": "no_compatible_slot_above_reserve"})
        else:
            dest = free[group].pop(0)
            decisions.append({"workload": jid, "source_gpu": sid, "destination_gpu": dest,
                              "action": "operator_checkpoint_stop_restart"})
    counts = Counter(_group(slots[sid]) for sid in usable)
    groups = set(counts) | set(reservations) | {_group(s) for s in slots.values()}
    capacity = []
    for group in sorted(groups):
        min_free, min_ready = reservations.get(group, (0, 0))
        capacity.append({"profile": group[0], "trust_domain": group[1],
                         "ready_slots": counts[group], "free_after_restarts": len(free[group]),
                         "min_ready": min_ready, "min_free": min_free,
                         "ready_shortfall": max(0, min_ready - counts[group]),
                         "reserve_shortfall": max(0, min_free - len(free[group]))})
    feasible = not blocked and all(not c["ready_shortfall"] and not c["reserve_shortfall"]
                                   for c in capacity)
    return {"feasible": feasible, "selected_fault_gpu_ids": sorted(lost),
            "unavailable_gpu_ids": sorted(set(slots) - usable),
            "restart_recommendations": decisions, "blocked_workloads": blocked,
            "capacity": capacity}


def rehearse(snapshot, scenarios):
    """Each scenario is independent; multi-fault loss is the union of selectors."""
    slots, jobs, reservations = validate(snapshot)
    if not isinstance(scenarios, list) or len(scenarios) > MAX_SCENARIOS:
        raise ValueError("invalid scenarios")
    names = set()
    baseline = _evaluate(slots, jobs, reservations, set())
    results = []
    for scenario in scenarios:
        name = _name(scenario.get("name"), "scenario name")
        if name in names:
            raise ValueError("duplicate scenario name")
        names.add(name)
        selectors = scenario["faults"]
        if not selectors:
            raise ValueError("fault scenario requires selectors")
        results.append({"name": name, **_evaluate(slots, jobs, reservations, _lost(slots, selectors))})
    return {"mode": "offline_rehearsal", "snapshot_sha256": snapshot_digest(snapshot),
            "baseline": baseline, "scenarios": results,
            "all_feasible": baseline["feasible"] and all(s["feasible"] for s in results),
            "limits": "Operator-supplied slot inventory only; no live admission, checkpoint, "
                      "fault injection, hardware probe or SLA verification."}


def maintenance_plan(snapshot, selectors, *, operator, expected_sha256, authorized=False):
    """Generate a read-only, explicitly acknowledged maintenance runbook.

    The authorization is an operator attestation, not authentication. The
    resulting plan is never executable and cannot grant cluster privileges.
    """
    _name(operator, "operator")
    if authorized is not True:
        raise ValueError("explicit maintenance planning acknowledgement required")
    digest = snapshot_digest(snapshot)
    if expected_sha256 != digest:
        raise ValueError("stale or incorrect inventory revision digest")
    slots, jobs, reservations = validate(snapshot)
    selected = _lost(slots, selectors)
    if not selected:
        raise ValueError("maintenance target required")
    result = _evaluate(slots, jobs, reservations, selected)
    runbook = [
        "Reconcile snapshot with live GPU UUIDs, fault labels and active workloads again.",
        "Obtain the actual cluster change approval, maintenance window and rollback owner.",
        "If feasible is false, stop; increase compatible capacity or resolve blocked workloads.",
        "Use existing cluster access controls to stop new admissions to selected GPUs.",
        "Verify application checkpoint/restore, storage and tenant isolation before each restart.",
        "Restart only approved workloads on verified available compatible GPUs; verify results.",
        "Abort and escalate if capacity, health or workload state differs from the snapshot.",
        "After maintenance, verify hardware and workload health; explicitly re-enable admissions.",
        "Record measured recovery time and data loss; do not infer RTO/RPO from this plan."
    ]
    return {"mode": "maintenance_runbook_only", "operator_attestation": operator,
            "snapshot_sha256": digest, "safe_to_consider": result["feasible"],
            "assessment": result, "runbook": runbook,
            "execution_authorized": False, "live_changes": 0}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("digest")
    r = sub.add_parser("rehearse")
    r.add_argument("scenarios")
    m = sub.add_parser("maintenance")
    m.add_argument("selectors")
    m.add_argument("--operator", required=True)
    m.add_argument("--snapshot-sha256", required=True)
    m.add_argument("--acknowledge-planning-only", action="store_true")
    args = parser.parse_args(argv)
    try:
        with open(args.snapshot, encoding="utf-8") as f:
            snapshot = json.load(f)
        if args.command == "digest":
            validate(snapshot)
            print(snapshot_digest(snapshot))
            return 0
        path = args.scenarios if args.command == "rehearse" else args.selectors
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if args.command == "rehearse":
            result = rehearse(snapshot, data)
            passed = result["all_feasible"]
        else:
            result = maintenance_plan(snapshot, data, operator=args.operator,
                                      expected_sha256=args.snapshot_sha256,
                                      authorized=args.acknowledge_planning_only)
            passed = result["safe_to_consider"]
        print(json.dumps(result, indent=2))
        return 0 if passed else 2
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())

"""Read-only static slice reallocation rehearsal, never writes live policy.

A layout ownership/size/profile change changes the durable Hub policy hash.
It is not a runtime model idle/reclaim operation; users need separately
reviewed policy migration and complete old process/device reconciliation.
"""
import argparse
import hashlib
import json
import math
import time
from software_slices import parse_layout,ID


def plan(old_raw,new_raw,worker_id,snapshot,proposed_tenants,now=None):
    now=time.time() if now is None else now
    if type(worker_id) is not str or not ID.fullmatch(worker_id):raise ValueError("invalid parent Worker")
    old=parse_layout(old_raw,"vllm");new=parse_layout(new_raw,"vllm")
    if not old.heterogeneous or not new.heterogeneous:raise ValueError("reallocation planner requires explicit model profile maps")
    if old.device_total_mib!=new.device_total_mib:raise ValueError("physical capacity changes require a separate inventory review")
    if type(proposed_tenants) is not dict:raise ValueError("proposed enrolled tenant contract needed")
    for s in new.slices:
        p=proposed_tenants.get(s.tenant)
        if not isinstance(p,dict) or p.get("software_slice_only") is not True or p.get("profiles")!=[s.profile] or p.get("routing_mode","fair")!="fair":
            raise ValueError("proposed slice owner lacks exact exclusive fair profile")
    changes=[]
    for label in sorted({s.id for s in old.slices}|{s.id for s in new.slices}):
        a=old.by_id(label);b=new.by_id(label)
        left=a.raw() if a else None;right=b.raw() if b else None
        if left!=right or (a and b and old.model_contract(a.profile)!=new.model_contract(b.profile)):
            changes.append({"slice":label,"before":left,"after":right,"model_contract_changed":bool(a and b and old.model_contract(a.profile)!=new.model_contract(b.profile))})
    if old.digest==new.digest:raise ValueError("no layout change")
    if type(snapshot) is not dict or set(snapshot)!={"observed_at","summary"}:raise ValueError("explicit timestamped admin snapshot required")
    at=snapshot["observed_at"]
    if type(at) not in (int,float) or not math.isfinite(at) or not 0<=now-at<=60:raise ValueError("snapshot must be recent and not future-dated")
    data=snapshot["summary"]
    if type(data) is not dict or type(data.get("workers")) is not list or type(data.get("queues")) is not list:raise ValueError("invalid admin snapshot")
    matches=[w for w in data["workers"] if w.get("id")==worker_id]
    if len(matches)!=1:raise ValueError("exact parent Worker required")
    w=matches[0]
    if w.get("software_slice_layout_sha256")!=old.digest or parse_layout(w.get("software_slice_layout"),"vllm").digest!=old.digest:raise ValueError("old layout does not match admin state")
    blockers=[]
    if w.get("drained") is not True or w.get("state")!="offline":blockers.append("old parent must be drained and reported offline")
    if type(w.get("faults")) is not list or w.get("faults"):blockers.append("resolve hardware incidents and reconcile GPU state")
    if any(q.get("queued")!=0 for q in data["queues"]):blockers.append("queue must be empty before coordinated policy migration")
    if any(x.get("state") in ("busy","quarantined") for x in data["workers"]):blockers.append("busy or quarantined worker requires reconciliation")
    # Summary cannot independently confirm that stopped workers released CUDA
    # contexts, no hidden/running receipts, or old process groups are gone.
    required=["stop admission, independently confirm all leases and results reconciled",
              "verify old parent, model rank groups and CUDA contexts stopped using host/device evidence",
              "verify independent backup and reviewed coordinated policy-hash migration; existing upgrade.py is unchanged-policy only",
              "verify new immutable layout, model manifests, device memory and all Hub/Worker config digests before separate deployment"]
    bound={"worker":worker_id,"old":old.digest,"new":new.digest,"snapshot":snapshot,"proposed_tenants":proposed_tenants}
    return {"scope":"OFFLINE_STATIC_REALLOCATION_PLAN_ONLY","plan_sha256":hashlib.sha256(json.dumps(bound,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest(),
            "worker":worker_id,"old_layout_sha256":old.digest,"new_layout_sha256":new.digest,
            "old_unallocated_mib":old.device_total_mib-old.reserve_mib-old.budget_mib,
            "new_unallocated_mib":new.device_total_mib-new.reserve_mib-new.budget_mib,
            "changes":changes,"snapshot_blockers":blockers,"snapshot_preconditions_clear":not blockers,
            "additional_operator_evidence_required":required,"live_mutation_performed":False,"safe_to_apply_live":False}


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--plan",required=True,help="local JSON inputs only");a=p.parse_args()
    with open(a.plan,encoding="utf8") as f:v=json.load(f)
    out=plan(v["old_layout"],v["new_layout"],v["worker"],v["snapshot"],v["proposed_tenants"])
    print(json.dumps(out,indent=2));return 0 if out["snapshot_preconditions_clear"] else 2

if __name__=="__main__":raise SystemExit(main())

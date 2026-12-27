"""Bounded read-only accounting views. Static jobs and serving requests are separate.

No new metering, pricing, hardware attestation, database schema, or billing engine.
"""
import json
import math

MAX_GROUPS=512
MAX_WORKERS=128

def finite(value):
    if value is None:return None
    v=float(value)
    if not math.isfinite(v) or v<0:raise ValueError("invalid accounting observation")
    return v

def integer(value):
    v=int(value)
    if v<0 or v!=value:raise ValueError("invalid accounting count")
    return v

def totals(db,query,day):
    return integer(db.execute(query,(day,)).fetchone()[0])

def coverage(rows,total,column):
    included=sum(row[column] for row in rows)
    if included>total:raise ValueError("accounting coverage inconsistent")
    return {"group_limit":MAX_GROUPS,"groups_returned":len(rows),"ledger_records":total,
            "grouped_records":included,"coverage_complete":included==total}

def gpu_observations(hub,now):
    names=sorted(hub.workers)[:MAX_WORKERS]
    markers=",".join("?" for _ in names)
    records={r["id"]:r for r in hub.db.execute(
        "SELECT p.id,p.physical_id,p.session,p.state,p.seen,i.session AS telemetry_session,"
        "i.seen AS telemetry_seen,i.report FROM peers p LEFT JOIN inventory i ON p.id=i.worker "
        "WHERE p.id IN ("+markers+")",tuple(names)).fetchall()} if names else {}
    out=[]
    for wid in names:
        p=hub.workers[wid]
        if p.backend=="cpu":continue
        r=records.get(wid);physical=r["physical_id"] if r else None
        age=now-r["telemetry_seen"] if r and r["telemetry_seen"] is not None else None
        fresh=bool(r and physical and r["state"] in ("ready","busy") and
                   0<=now-r["seen"]<=hub.timeout and r["session"]==r["telemetry_session"] and
                   age is not None and 0<=age<=hub.timeout and r["report"])
        report=json.loads(r["report"]) if fresh else None
        if report and report["uuid"].lower()!=physical.lower():report=None
        out.append({"worker":wid,"backend":p.backend,"current_reported_physical_id":physical,
                    "worker_state":r["state"] if r else "unregistered",
                    "telemetry_fresh":bool(report),"telemetry_age_s":finite(age) if age is not None and age>=0 else None,
                    "reported_gpu_model":report["model"] if report else None,
                    "reported_util_pct":finite(report["util_pct"]) if report else None,
                    "reported_total_mib":integer(report["total_mib"]) if report else None,
                    "reported_free_mib":integer(report["free_mib"]) if report else None,
                    "configured_worker_rate_yuan_per_hour":finite(p.rate_yuan_hour) if p.rate_yuan_hour>0 else None,
                    "historical_estimated_cost_yuan":None,
                    "historical_gpu_attribution":False})
    return {"source":"current session-bound worker-reported telemetry; not independently verified, may be simulated",
            "configured_worker_count":len(hub.workers),"worker_scan_limit":MAX_WORKERS,
            "worker_scan_complete":len(names)==len(hub.workers),"observations":out,
            "hardware_verified":False,"historical_gpu_cost_available":False,
            "utilization_is_time_weighted":False}

def static(hub):
    with hub.tx():
        now=hub._now();day=int(now//86400)
        total=totals(hub.db,"SELECT COUNT(*) FROM jobs WHERE day=?",day)
        rows=hub.db.execute("""SELECT tenant,profile,worker,COUNT(*) AS jobs,
            SUM(units) AS requested_units,
            SUM(CASE WHEN status='succeeded' THEN 1 ELSE 0 END) AS succeeded_jobs,
            SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_jobs,
            SUM(CASE WHEN status='lost' THEN 1 ELSE 0 END) AS lost_jobs,
            SUM(CASE WHEN status='queued' THEN 1 ELSE 0 END) AS queued_jobs,
            SUM(CASE WHEN status='running' THEN 1 ELSE 0 END) AS running_jobs,
            SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END) AS cancelled_jobs,
            SUM(CASE WHEN status='expired' THEN 1 ELSE 0 END) AS expired_jobs,
            SUM(lost_attempts) AS unattributed_lost_attempts,
            SUM(CASE WHEN status IN ('succeeded','failed') THEN seconds ELSE 0 END) AS settled_wall_seconds,
            SUM(CASE WHEN status IN ('succeeded','failed') AND cost_known=1 THEN 1 ELSE 0 END) AS priced_settled_jobs,
            SUM(CASE WHEN status IN ('succeeded','failed') AND cost_known=0 THEN 1 ELSE 0 END) AS unpriced_settled_jobs,
            SUM(CASE WHEN status IN ('succeeded','failed') AND cost_known=1 THEN cost ELSE 0 END) AS priced_cost,
            SUM(CASE WHEN completion_deadline IS NOT NULL AND ended IS NOT NULL AND status!='cancelled' THEN 1 ELSE 0 END) AS sla_terminal_jobs,
            SUM(CASE WHEN completion_deadline IS NOT NULL AND status='succeeded' AND ended<=completion_deadline THEN 1 ELSE 0 END) AS sla_met_jobs,
            SUM(CASE WHEN completion_deadline IS NOT NULL AND ended IS NULL AND completion_deadline<=? THEN 1 ELSE 0 END) AS sla_overdue_open_jobs
            FROM jobs WHERE day=? GROUP BY tenant,profile,worker ORDER BY tenant,profile,worker NULLS FIRST LIMIT ?""",
            (now,day,MAX_GROUPS)).fetchall()
        groups=[]
        for r in rows:
            d={k:r[k] for k in ("tenant","profile","worker")}
            for key in ("jobs","requested_units","succeeded_jobs","failed_jobs","lost_jobs","queued_jobs","running_jobs",
                        "cancelled_jobs","expired_jobs","unattributed_lost_attempts","priced_settled_jobs","unpriced_settled_jobs",
                        "sla_terminal_jobs","sla_met_jobs","sla_overdue_open_jobs"):
                d[key]=integer(r[key])
            d["settled_attributed_worker_wall_seconds"]=finite(r["settled_wall_seconds"])
            d["estimated_known_cost_yuan"]=finite(r["priced_cost"]) if d["priced_settled_jobs"] else None
            d["sla_terminal_attainment_fraction"]=d["sla_met_jobs"]/d["sla_terminal_jobs"] if d["sla_terminal_jobs"] else None
            groups.append(d)
        gpu=gpu_observations(hub,now)
    return {"scope":"STATIC_JOB_LEDGER","utc_submission_day":day,"as_of":now,
            "database":"postgresql" if getattr(hub.db,"is_postgres",False) else "sqlite_test",
            "dimensions":["tenant","profile","worker"],
            "rows":groups,"coverage":coverage(groups,total,"jobs"),
            "worker_attribution":"last/current ledger worker, null when unassigned; lost-attempt resource use not attributable",
            "cost_basis":"configured rate times attributed worker-reported wall time; CPU zero is a fixture convention; not invoice or physical GPU cost",
            "cost_accounting_complete":False,
            "sla_basis":"terminal jobs with configured completion deadline, excluding cancelled; open overdue shown separately",
            "gpu":gpu}

def serving(plane):
    if plane is None:return {"enabled":False}
    l=plane.ledger
    with l.tx():
        now=l.now();day=int(now//86400)
        total=totals(l.db,"SELECT COUNT(*) FROM gf_serving_receipts WHERE day=?",day)
        rows=l.db.execute("""SELECT tenant,model,replica,COUNT(*) AS requests,
            SUM(CASE WHEN state='succeeded' THEN 1 ELSE 0 END) AS succeeded_requests,
            SUM(CASE WHEN state='uncertain' THEN 1 ELSE 0 END) AS uncertain_requests,
            SUM(CASE WHEN state='running' THEN 1 ELSE 0 END) AS running_requests,
            SUM(CASE WHEN state='pending' THEN 1 ELSE 0 END) AS pending_requests,
            SUM(CASE WHEN state='rejected' THEN 1 ELSE 0 END) AS rejected_requests,
            SUM(CASE WHEN state='reconciled' THEN 1 ELSE 0 END) AS reconciled_requests,
            SUM(charged) AS quota_charged_tokens,
            SUM(CASE WHEN state='succeeded' THEN COALESCE(input_tokens,0) ELSE 0 END) AS successful_input_tokens,
            SUM(CASE WHEN state='succeeded' THEN COALESCE(output_tokens,0) ELSE 0 END) AS successful_output_tokens,
            SUM(CASE WHEN state='succeeded' AND input_tokens IS NOT NULL AND output_tokens IS NOT NULL THEN 1 ELSE 0 END) AS measured_token_requests,
            COUNT(CASE WHEN state='succeeded' THEN wall ELSE NULL END) AS wall_samples,
            AVG(CASE WHEN state='succeeded' THEN wall ELSE NULL END) AS successful_mean_wall_seconds
            FROM gf_serving_receipts WHERE day=? GROUP BY tenant,model,replica ORDER BY tenant,model,replica NULLS FIRST LIMIT ?""",
            (day,MAX_GROUPS)).fetchall()
        groups=[]
        for r in rows:
            d={k:r[k] for k in ("tenant","model","replica")}
            for key in ("requests","succeeded_requests","uncertain_requests","running_requests","pending_requests","rejected_requests","reconciled_requests",
                        "quota_charged_tokens","successful_input_tokens","successful_output_tokens","measured_token_requests","wall_samples"):
                d[key]=integer(r[key])
            d["successful_mean_wall_seconds"]=finite(r["successful_mean_wall_seconds"])
            d["estimated_known_cost_yuan"]=None
            d["historical_physical_gpu_id"]=None
            d["sla_terminal_attainment_fraction"]=None
            groups.append(d)
    return {"enabled":True,"scope":"SERVING_RECEIPT_LEDGER","utc_submission_day":day,"as_of":now,
            "database":"postgresql" if l.pg else "sqlite_test",
            "dimensions":["tenant","model","replica"],"rows":groups,"coverage":coverage(groups,total,"requests"),
            "token_basis":"successful engine-reported tokens; quota charged tokens can include reservations and uncertainty",
            "cost_basis":"no reviewed serving price or resource-time attribution; concurrent request wall times cannot be added as GPU time",
            "cost_accounting_complete":False,"sla_basis":"no per-receipt configured completion target in serving ledger",
            "hardware_verified":False}

def report(hub,plane=None):
    # The two ledgers are distinct, sequential snapshots, not one global transaction.
    return {"scope":"PRIVILEGED_RESOURCE_ACCOUNTING_NOT_BILLING","static":static(hub),"serving":serving(plane),
            "hardware_verified":False,"physical_gpu_cost_available":False,
            "actual_savings_yuan":None,"actions_executed":0}

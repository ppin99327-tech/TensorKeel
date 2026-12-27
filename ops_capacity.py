"""Read-only operator triage and bounded queue pressure forecasts.

Forecasts are in jobs, not GPUs or throughput. Static Worker pool only.
"""
import math
import statistics
import time
from collections import Counter

def _integer(value, lo=0, hi=10**9):
    if type(value) is not int or not lo<=value<=hi:
        raise ValueError("invalid capacity observation")
    return value

def _number(value, lo=0, hi=10**12):
    if type(value) not in (int,float) or not math.isfinite(value) or not lo<=value<=hi:
        raise ValueError("invalid capacity observation")
    return float(value)

def forecast(rows, slots, *, now):
    """Recent one-minute samples only. Reject gaps, changed capacity, stale data."""
    samples=[]
    for r in rows[-61:]:
        if r.get("node")!="__cluster__":continue
        stamp=_number(r["ts"])
        if now-3600<=stamp<=now:
            samples.append((stamp,_integer(r["slots"]),_integer(r["online"]),
                            _integer(r["available"]),_integer(r["queued"])))
    def unavailable(reason):
        return {"status":"insufficient_observation","reason":reason,"sample_count":len(samples),
                "queue_15m":None,"queue_60m":None,"jobs_per_minute":None}
    if len(samples)<10 or now-samples[-1][0]>150:return unavailable("insufficient_or_stale")
    if any(not 0<b[0]-a[0]<=150 for a,b in zip(samples,samples[1:])):
        return unavailable("sample_gap")
    if any(s[1]!=slots or s[2]!=slots for s in samples):
        return unavailable("capacity_changed_or_offline")
    if (samples[-1][0]-samples[0][0])<540:return unavailable("insufficient_or_stale")
    # Median of pairwise slopes resists a single burst. Cap by actual range,
    # avoid claiming confidence intervals or equipment sizing from queue data.
    slopes=[(b[4]-a[4])*60/(b[0]-a[0]) for i,a in enumerate(samples) for b in samples[i+1:]]
    rate=statistics.median(slopes)
    last=samples[-1][4]
    return {"status":"trend_only","reason":"linear_recent_net_queue_trend",
            "sample_count":len(samples),"latest_sample_at":samples[-1][0],
            "queue_15m":max(0,round(last+15*rate)),"queue_60m":max(0,round(last+60*rate)),
            "jobs_per_minute":round(rate,3),"last_observed_queue":last}

def overview(summary,history,*,now=None):
    now=time.time() if now is None else _number(now)
    workers=summary["workers"]
    if not isinstance(workers,list) or len(workers)>128:raise ValueError("invalid workers")
    if not isinstance(history,list) or len(history)>61:raise ValueError("invalid history")
    ids=set(); nodes=Counter();online_nodes=Counter(); profiles={}; reasons=Counter()
    ready=online=0;offline=0;drained=0;faulted=0;cpu=0;non_cpu=0
    for w in workers:
        wid=w["id"];node=w["node"]
        if not isinstance(wid,str) or wid in ids or not isinstance(node,str) or not node:
            raise ValueError("invalid worker identity")
        ids.add(wid);nodes[node]+=1
        cpu+=w["backend"]=="cpu";non_cpu+=w["backend"]!="cpu"
        live=w["state"] in ("ready","busy");available=live and _integer(w["capacity_bytes"],hi=2**63-1)>0 and not w["drained"]
        online+=live;ready+=available;offline+=not live;drained+=bool(w["drained"])
        faulted+=bool(w.get("faults")) or w["state"]=="quarantined"
        if live:online_nodes[node]+=1
        profile=w["profile"]; row=profiles.setdefault(profile,{"profile":profile,"configured":0,"online":0,"available":0,"queued":0,"oldest_wait_s":0})
        row["configured"]+=1;row["online"]+=live;row["available"]+=available
        if not available:reasons["drained" if w["drained"] else "offline" if not live else "busy_or_limited"]+=1
    for q in summary["queues"]:
        profile=q["profile"];row=profiles.setdefault(profile,{"profile":profile,"configured":0,"online":0,"available":0,"queued":0,"oldest_wait_s":0})
        row["queued"]+=_integer(q["queued"]);row["oldest_wait_s"]=max(row["oldest_wait_s"],_number(q["oldest_wait_s"]))
    priorities=[]
    if faulted:priorities.append({"code":"hardware_fault","count":faulted,"severity":"critical"})
    if offline:priorities.append({"code":"offline_worker","count":offline,"severity":"warning"})
    if drained:priorities.append({"code":"maintenance","count":drained,"severity":"info"})
    for row in sorted(profiles.values(),key=lambda r:(-r["queued"],r["profile"])):
        if row["queued"] and not row["available"]:
            priorities.append({"code":"queue_without_available_worker","count":row["queued"],"profile":row["profile"],"severity":"warning"})
    current_queue=sum(r["queued"] for r in profiles.values())
    trend=forecast(history,len(workers),now=now)
    if trend["status"]=="trend_only" and (online!=len(workers) or trend["last_observed_queue"]!=current_queue):
        trend={"status":"insufficient_observation","reason":"current_state_changed","sample_count":trend["sample_count"],"queue_15m":None,"queue_60m":None,"jobs_per_minute":None}
    return {"scope":"STATIC_WORKER_POOL_ONLY","observed_at":now,"configured_workers":len(workers),
            "cpu_workers":cpu,"non_cpu_workers":non_cpu,"online_workers":online,"available_workers":ready,
            "queued_jobs":current_queue,"worker_counts_by_node":dict(sorted(nodes.items())),
            "worst_single_node_model_remaining_online_workers":max(0,online-max(online_nodes.values(),default=0)),
            "physical_failure_domains_verified":False,"profiles":sorted(profiles.values(),key=lambda r:r["profile"]),
            "priorities":priorities,"queue_forecast":trend,"actions_executed":0}

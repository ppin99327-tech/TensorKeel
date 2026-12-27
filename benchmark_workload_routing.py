"""Paired deterministic application-router CPU simulation; NO GPU or model execution."""
import argparse,json,math
from serving_engines import ServingRouter,RouterError,normalize

METRICS={"running":"fixture_running","waiting":"fixture_waiting"}
def spec(replica,domain,rate,capacity=10000):
    return {"engine":"vllm","endpoint":"http://127.0.0.1:1","model":"demo","upstream_model":"synthetic","capabilities":["completion"],"max_inflight":4,"max_context":2048,"queue_metrics":METRICS,
            "workload":{"kv_metric":"fixture_kv","kv_limit":.85,"capacity_units":capacity,"units_per_second":rate,"fault_domain":domain}}
class FixedCountRouter(ServingRouter):
    """Same strict eligibility; only ranking differs, not quota or safety."""
    def _workload_score(self,r,s,units,preferred,domains,target):
        if super()._workload_score(r,s,units,preferred,domains,target) is None:return None
        running=max(s["inflight"],s["running"])
        return ((running+s["waiting"])/r.max_inflight,running/r.max_inflight,not preferred,s["assigned"],r.id)
SCENARIOS={
    "heterogeneous":{"rates":[300,1000,1000],"kv":[.3,.05,.05],"burst":3},
    "uniform":{"rates":[1000,1000,1000],"kv":[.05,.05,.05],"burst":2},
    "saturated":{"rates":[500,500,500],"kv":[.55,.55,.55],"burst":12},
    "rack_failure":{"rates":[700,700,700],"kv":[.05,.05,.05],"burst":4,"failure":8},
    "unexpected_slowdown":{"rates":[300,1000,1000],"kv":[.3,.05,.05],"burst":3,"slowdown":6},
}
def p95(values):return sorted(values)[math.ceil(.95*len(values))-1] if values else None
def run(name,offered,fixed=False):
    cfg=SCENARIOS[name];ids=["a","b","c"]
    router=(FixedCountRouter if fixed else ServingRouter)({"replicas":{k:spec(k,"rack-1" if i<2 else "rack-2",cfg["rates"][i]) for i,k in enumerate(ids)},"tenant_sla_seconds":{"priority":2,"standard":5}})
    # Simulator directly supplies reviewed-shaped telemetry; no network or actual inference.
    import time
    active={};completed={"priority":[],"standard":[]};counts={t:{"offered":0,"accepted":0,"rejected":0,"uncertain":0,"good":0} for t in completed}
    finished_units=0;peak_domain=0;last=0;reasons={};violations=0
    busy_replica_ticks=0;active_request_ticks=0;available_replica_ticks=0;post_fault_first_completion=None
    offered_i=0
    for tick in range(10000):
        failed=tick>=cfg.get("failure",10**9)
        for rid,(lease,t,arrival,finish,units) in list(active.items()):
            if failed and lease.replica_id in ("a","b"):
                counts[t]["uncertain"]+=1;router.release(lease);del active[rid]
            elif finish<=tick:
                dt=tick-arrival;completed[t].append(dt);counts[t]["good"]+=dt<=(2 if t=="priority" else 5);finished_units+=units;router.release(lease);del active[rid]
                if failed and arrival>=cfg["failure"] and post_fault_first_completion is None:post_fault_first_completion=tick
        for i,k in enumerate(ids):
            router.stats[k].update(healthy=not(failed and k in ("a","b")),checked=time.monotonic(),running=0,waiting=0,kv_fraction=cfg["kv"][i])
        for _ in range(min(cfg["burst"],offered-offered_i)):
            i=offered_i;offered_i+=1;t="priority" if i%3==0 else "standard"
            length=(40,1200,80,400,1600,80)[i%6];req={"model":"demo","operation":"completion","input":"x"*length,"stream":False,"max_tokens":128}
            counts[t]["offered"]+=1
            try:lease=router.reserve(t,req)
            except RouterError as e:counts[t]["rejected"]+=1;reasons[e.code]=reasons.get(e.code,0)+1;continue
            counts[t]["accepted"]+=1;units=normalize(req)[1];idx=ids.index(lease.replica_id);actual=cfg["rates"][idx]
            if tick>=cfg.get("slowdown",10**9) and idx in (1,2):actual=100
            # Service durations are scenario assumptions, not measurements.
            duration=max(1,math.ceil(units/actual));active[lease.id]=(lease,t,tick,tick+duration,units)
            w=router.replicas[lease.replica_id].workload;s=router.stats[lease.replica_id]
            violations+=s["work_units"]>math.floor(w["capacity_units"]*(w["kv_limit"]-s["kv_fraction"]))
        peak_domain=max(peak_domain,sum(l.replica_id in ("a","b") for l,*_ in active.values()),sum(l.replica_id=="c" for l,*_ in active.values()))
        last=tick
        if offered_i==offered and not active:break
        # Each interval [tick,tick+1) has a modeled replica/slot occupancy.
        # Idle demand is included, failed replicas are excluded from available denominator.
        busy_replica_ticks+=len({lease.replica_id for lease,*_ in active.values()})
        active_request_ticks+=len(active)
        available_replica_ticks+=1 if failed else len(ids)
    for _,t,*_ in active.values():counts[t]["uncertain"]+=1
    total=sum(map(len,completed.values()));good=sum(c["good"] for c in counts.values())
    return {"offered":offered,"slo_good_fraction_all_offers":good/offered,
            "slo_good_fraction_by_tenant":{t:c["good"]/c["offered"] if c["offered"] else None for t,c in counts.items()},
            "modeled_busy_replica_fraction":busy_replica_ticks/max(1,available_replica_ticks),
            "modeled_active_slot_fraction":active_request_ticks/max(1,available_replica_ticks*4),
            "modeled_busy_replica_ticks":busy_replica_ticks,"modeled_available_replica_ticks":available_replica_ticks,
            "modeled_fault_to_new_offer_completion_ticks":post_fault_first_completion-cfg["failure"] if post_fault_first_completion is not None else None,
            "modeled_dispatch_attempts":sum(c["accepted"] for c in counts.values()),
            "modeled_retries":0,"charge_ledger_executed":False,"actual_gpu_utilization":None,"actual_cost":None,"completed":total,"unfinished":len(active),"counts":counts,"rejection_reasons":reasons,"completion_p95_ticks":{t:p95(v) for t,v in completed.items()},"elapsed_ticks":last,"goodput_per_tick":good/max(1,last),"estimated_units_completed":finished_units,"estimated_headroom_violations":violations,"peak_active_fault_domain":peak_domain}
def matrix(sizes=(32,96,192)):
    return {"scope":"CPU router simulation, synthetic service and fault assumptions, no GPU/model/network throughput","gpu_used":False,"model_executed":False,"charge_ledger_executed":False,"tick_definition":"synthetic discrete-time interval, not measured seconds","pairs":[{"scenario":name,"offered":n,"fixed_count_same_guard":run(name,n,True),"workload":run(name,n)} for name in SCENARIOS for n in sizes]}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--jobs",type=int);a=p.parse_args()
    if a.jobs is not None and not 1<=a.jobs<=1000:p.error("jobs must be 1–1000")
    out=matrix((a.jobs,) if a.jobs else (32,96,192));print(json.dumps(out,indent=2))
    if any(r["estimated_headroom_violations"] or r["unfinished"] or sum(c["offered"] for c in r["counts"].values())!=r["offered"] or sum(c["rejected"]+c["uncertain"] for c in r["counts"].values())+r["completed"]!=r["offered"] for pair in out["pairs"] for r in (pair["fixed_count_same_guard"],pair["workload"])):raise SystemExit(2)

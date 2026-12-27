"""Local repeatable SQLite scheduling/overload scenarios with synthetic engine pressure.

No model execution, GPU or inferred hardware throughput. Service ticks are scenario inputs.
Actual local claim latency measures Python/ledger operations only.
"""
import argparse,json,math,time,uuid,itertools
from unittest.mock import patch
from broker import BrokerError
from hub import Hub,Policy,WorkerPolicy
from inference import VLLMBackend

SCENARIOS={
    "mixed":dict(hot_ticks=5,cool_ticks=1,hot_fraction=.55,cool_fraction=.1,lengths=(64,128,192,256,320,384),burst=0,quota=False),
    "low_pressure":dict(hot_ticks=1,cool_ticks=1,hot_fraction=.1,cool_fraction=.1,lengths=(64,128,192,256,320,384),burst=0,quota=False),
    "skewed":dict(hot_ticks=3,cool_ticks=1,hot_fraction=.70,cool_fraction=.1,lengths=(64,64,64,1024,1536,768),burst=8,quota=False),
    "saturated":dict(hot_ticks=3,cool_ticks=2,hot_fraction=.70,cool_fraction=.45,lengths=(64,128,192,256,384,512),burst=16,quota=True),
}
TAIL_SCENARIOS={**SCENARIOS,
    "steady_odd_mix":dict(hot_ticks=4,cool_ticks=2,hot_fraction=.58,cool_fraction=.15,lengths=(192,96,768,384,128,512,256),burst=7,quota=False),
    "cold_slower_than_hot":dict(hot_ticks=1,cool_ticks=4,hot_fraction=.6,cool_fraction=.1,lengths=(64,192,256,512,96),burst=9,quota=False),
    "heavy_ordinary":dict(hot_ticks=6,cool_ticks=2,hot_fraction=.55,cool_fraction=.1,lengths=(768,64,128,640,96,192),burst=0,quota=False),
    "short_tight_quota":dict(hot_ticks=3,cool_ticks=1,hot_fraction=.55,cool_fraction=.3,lengths=(64,96,128,160,192),burst=8,quota=True),
}
STRESS_SCENARIOS={
    "peer_slowdown":{**SCENARIOS["mixed"],"switch_tick":10,"cool_ticks_late":8},
    "peer_slowdown_mid_tail":{**SCENARIOS["mixed"],"switch_tick":11,"cool_ticks_late":12},
    "peer_slowdown_last_batch":{**SCENARIOS["mixed"],"switch_tick":12,"cool_ticks_late":12},
}
class ObservedHub(Hub):
    tail_deferrals=0
    def _tail_defer(self,*args):
        result=super()._tail_defer(*args)
        if result:self.tail_deferrals+=1
        return result

class PriorPressureHub(ObservedHub):
    """Retain the exact 0.34 first-candidate deferral rule for A/B comparisons."""
    def _kv_defer(self,wid,rows,own_capacity,has_larger_fit,may_batch_all):
        first=rows[0];p=self.workers[wid];now=self._now()
        if not p.kv_capacity_bytes or now-first["created"]>=2:return False
        if first["completion_deadline"] is not None and first["completion_deadline"]-now<=2:return False
        own=own_capacity["kv_cache"]
        if not own:return False
        def pressure(cache):return (cache.get("waiting",0),cache.get("running",0),cache["used_fraction"])
        peers,capacities=self._snapshot()
        for oid,other in peers.items():
            op=self.workers[oid];c=capacities[oid]
            if oid==wid or other["state"]!="ready" or op.backend!="vllm" or op.profile!=p.profile or op.trust_domain!=p.trust_domain or not op.kv_capacity_bytes or op.engine_revision!=p.engine_revision or first["bytes"]>c["capacity_bytes"] or not c["kv_cache"]:continue
            cache=c["kv_cache"]
            if ("waiting" in cache)!=("waiting" in own) or ("running" in cache)!=("running" in own):continue
            a,b=pressure(cache),pressure(own)
            if a[:2]<b[:2] or (a[:2]==b[:2] and a[2]+.05<b[2]):return True
        return False

def percentile(x,q):
    return sorted(x)[max(0,math.ceil(q*len(x))-1)] if x else None

def run(dynamic,n,scenario="mixed",prior=False,tail=False):
    # Local synchronous fixture only: stabilize equal-vfinish/id tie breaks.
    ids=itertools.count(1000000)
    with patch("hub.uuid.uuid4",side_effect=lambda:uuid.UUID(int=next(ids))):
        return _run(dynamic,n,scenario,prior,tail)

def _run(dynamic,n,scenario,prior,tail):
    cfg={**TAIL_SCENARIOS,**STRESS_SCENARIOS}[scenario];now=1000
    engine=VLLMBackend("fixed-model","none",1024,16384,tokenize=lambda s:list(s),transport=lambda body:{})
    tenants={k:Policy(w,1000,500000000,1000000,("llm",),wait_seconds=600,
                     max_pending_units=100 if cfg["quota"] else 0,max_running_units=30 if cfg["quota"] else 0)
             for k,w in (("priority",3),("standard",1))}
    workers={k:WorkerPolicy("node-"+k,"GPU-"+str(uuid.UUID(int=i)),"llm",4000000,8,backend="vllm",engine_revision="fixture",max_kv_utilization=.8,kv_capacity_bytes=4000000 if dynamic else 0,tail_drain=tail and dynamic) for i,k in enumerate(("hot","cool"),1)}
    h=(PriorPressureHub if prior else ObservedHub)(":memory:",tenants,workers,estimators={"llm":engine.describe},clock=lambda:now,timeout=30)
    sessions={k:str(uuid.UUID(int=i+10)) for i,k in enumerate(workers)}
    def tele(k):return dict(uuid=workers[k].physical_id,model="synthetic H100",driver="fixture",mig="Disabled",total_mib=81920,free_mib=10000,temperature_c=50,util_pct=10)
    def cache(k):
        f=cfg[k+"_fraction"];return dict(used_fraction=f,running=2 if f>.5 else 0,waiting=3 if f>.5 else 0)
    try:
        for k in workers:h.register(k,sessions[k],workers[k].physical_id,tele(k),cache(k))
        submitted={};completed={k:[] for k in tenants};accepted={k:0 for k in tenants};rejected={k:0 for k in tenants}
        queue_delays={k:[] for k in tenants};units={k:0 for k in tenants};assigned={k:0 for k in workers}
        busy={};decisions=[];over_budget_batches=quota_violations=idle_claims=0;peak_running={k:0 for k in tenants};pending={k:0 for k in tenants};peak_pending={k:0 for k in tenants}
        offered=0;tick=0
        while tick<=600:
            now=1000+tick
            for k in workers:
                h.heartbeat(k,sessions[k],tele(k),cache(k))
                if k in busy and busy[k][0]<=tick:
                    _,lease=busy.pop(k)
                    results=[dict(id=j["id"],status="succeeded",result={"text":"fixture"}) for j in lease["jobs"]]
                    h.finish(k,sessions[k],lease["lease"],results,1)
                    for j in lease["jobs"]:
                        t,arrival,u=submitted[j["id"]];completed[t].append(tick-arrival);units[t]+=u;pending[t]-=u
            for i in range(offered,min(n,offered+(cfg["burst"] or n))):
                tenant="priority" if i%3 else "standard";ln=cfg["lengths"][i%len(cfg["lengths"])]
                payload=dict(op="generate",prompt="x"*ln,max_tokens=64);u=engine.describe(payload)[2]
                try:j=h.submit(tenant,"llm",payload,"job-"+str(i))
                except BrokerError as e:
                    if str(e)!="tenant quota exceeded":raise
                    rejected[tenant]+=1
                else:
                    submitted[j]=(tenant,tick,u);accepted[tenant]+=1;pending[tenant]+=u;peak_pending[tenant]=max(peak_pending[tenant],pending[tenant])
                    quota_violations+=int(bool(tenants[tenant].max_pending_units and pending[tenant]>tenants[tenant].max_pending_units))
                offered+=1
            if offered==n and sum(map(len,completed.values()))==len(submitted):break
            for k in workers:
                if k in busy:continue
                start=time.perf_counter_ns();lease=h.claim(k,sessions[k],f"{k}-{tick}");decisions.append((time.perf_counter_ns()-start)/1e6)
                if not lease["jobs"]:
                    idle_claims+=1;continue
                assigned[k]+=len(lease["jobs"])
                byte_estimate=sum(engine.describe(j["payload"])[1] for j in lease["jobs"])
                headroom=math.floor(4000000*(.8-cache(k)["used_fraction"]))
                over_budget_batches+=int(byte_estimate>headroom)
                duration=cfg.get(k+"_ticks_late",cfg[k+"_ticks"]) if tick>=cfg.get("switch_tick",10**9) else cfg[k+"_ticks"]
                busy[k]=(tick+duration,lease)
                for j in lease["jobs"]:
                    t,arrival,_=submitted[j["id"]];queue_delays[t].append(tick-arrival)
            for t in tenants:
                u=sum(submitted[j["id"]][2] for _,lease in busy.values() for j in lease["jobs"] if submitted[j["id"]][0]==t)
                peak_running[t]=max(peak_running[t],u)
                quota_violations+=int(bool(tenants[t].max_running_units and u>tenants[t].max_running_units))
            tick+=1
        total=sum(map(len,completed.values()))
        # Illustrative fixed scenario target, not a real production SLO.
        target=12
        good={t:sum(v<=target for v in completed[t]) for t in tenants}
        return dict(policy="prior-pressure-aware" if prior else ("tail-drain" if tail else "pressure-aware" if dynamic else "legacy"),
                    submitted=n,accepted=sum(accepted.values()),completed=total,accepted_by_tenant=accepted,rejected_by_tenant=rejected,assigned=assigned,
                    synthetic_completion_ticks_p50={t:percentile(x,.5) for t,x in completed.items()},
                    synthetic_completion_ticks_p95={t:percentile(x,.95) for t,x in completed.items()},
                    synthetic_completion_ticks_max={t:max(x) if x else None for t,x in completed.items()},
                    synthetic_queue_ticks_p95={t:percentile(x,.95) for t,x in queue_delays.items()},synthetic_elapsed_ticks=tick,
                    synthetic_jobs_per_tick=round(total/max(1,tick),3),
                    illustrative_slo_ticks=target,synthetic_good_requests_by_tenant=good,
                    synthetic_confirmed_goodput_per_tick=round(sum(good.values())/max(1,tick),3),
                    synthetic_slo_attainment_offered_by_tenant={t:round(good[t]/max(1,accepted[t]+rejected[t]),6) for t in tenants},
                    synthetic_reserved_units_per_tick=round(sum(units.values())/max(1,tick),3),
                    completed_reserved_units_by_tenant=units,peak_running_units_by_tenant=peak_running,peak_pending_units_by_tenant=peak_pending,quota_violation_ticks=quota_violations,
                    actual_local_claim_ms_p95=round(percentile(decisions,.95) or 0,4),claim_calls=len(decisions),empty_claims=idle_claims,projected_over_budget_batches=over_budget_batches,tail_deferrals=h.tail_deferrals)
    finally:h.close()

def tail_matrix():
    """Paired comparisons at three sizes, not a search for favorable fixtures."""
    outcomes=[]
    for k,cfg in TAIL_SCENARIOS.items():
        for n in (32,96,192):
            base=run(True,n,k);new=run(True,n,k,tail=True)
            outcomes.append({"name":k,"offered":n,"scenario":cfg,"base":base,"tail_drain":new})
    stress=[]
    for k,cfg in STRESS_SCENARIOS.items():
        base=run(True,96,k);new=run(True,96,k,tail=True)
        stress.append({"name":k,"offered":96,"scenario":cfg,"base":base,"tail_drain":new})
    return {"scope":"LOCAL_SQLITE_HUB_TAIL_MATRIX_SYNTHETIC_ENGINE","gpu_used":False,"model_executed":False,
            "pairs":outcomes,"stress_pairs":stress}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--jobs",type=int,default=96);p.add_argument("--scenario",choices=(*TAIL_SCENARIOS,*STRESS_SCENARIOS,"all"),default="all");p.add_argument("--tail-matrix",action="store_true");a=p.parse_args()
    if not 1<=a.jobs<=1000:p.error("jobs must be 1–1000")
    if a.tail_matrix:
        result=tail_matrix();print(json.dumps(result,indent=2))
        if any(x["base"]["accepted"]!=x["tail_drain"]["accepted"] or any(x[k]["completed"]!=x[k]["accepted"] or x[k]["quota_violation_ticks"] or x[k]["projected_over_budget_batches"] for k in ("base","tail_drain")) for x in result["pairs"]+result["stress_pairs"]):raise SystemExit(2)
    else:
        names=list(SCENARIOS) if a.scenario=="all" else [a.scenario]
        result={"scope":"LOCAL_SQLITE_HUB_SYNTHETIC_ENGINE_COMPARISON","gpu_used":False,"model_executed":False,"scenarios":{}}
        for k in names:
            modes={"legacy":run(False,a.jobs,k),"prior_pressure_aware":run(True,a.jobs,k,prior=True),"pressure_aware":run(True,a.jobs,k),"tail_drain":run(True,a.jobs,k,tail=True)}
            result["scenarios"][k]={"scenario":{**TAIL_SCENARIOS,**STRESS_SCENARIOS}[k],**modes}
        print(json.dumps(result,indent=2))
        if any(r["completed"]!=r["accepted"] or r["quota_violation_ticks"] for v in result["scenarios"].values() for k,r in v.items() if k!="scenario") or any(v[k]["projected_over_budget_batches"] for v in result["scenarios"].values() for k in ("prior_pressure_aware","pressure_aware","tail_drain")):raise SystemExit(2)

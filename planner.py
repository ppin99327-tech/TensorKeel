"""Offline, deterministic capacity replay using *supplied* empirical p50/p90/rates.
No GPU benchmark or proprietary workload inference. FIFO arrivals, no real queuing engine.
"""
import argparse,json,math
from perf import estimate,choose
def replay(devices,trace,policy,billing_window=None):
    if policy not in ("fastest","cost_sla"):raise ValueError("unknown policy")
    if not devices or not trace:raise ValueError("devices and trace required")
    slots=[];costs={}
    for d in devices:
        count=d["count"];rate=d["hourly_rate"]
        if type(count) is not int or not 1<=count<=1024 or type(rate) not in (int,float) or not math.isfinite(rate) or rate<0:raise ValueError("invalid count/rate")
        profiles={}
        for shape,samples in d["samples"].items():
            p=estimate(samples,rate)
            if p:profiles[shape]=p
        for i in range(count):
            name=f'{d["class"]}:{i}'
            if name in costs:raise ValueError("duplicate class")
            slots.append(dict(id=name,until=0.0,p=profiles));costs[name]=rate
    if len(slots)>4096:raise ValueError("offline planner limit 4096 slots")
    total=0.;unknown=0;met=0;times=[];unsupported=0;attribution={}
    for j in sorted(trace,key=lambda x:x["arrival_s"]):
        arrival=j["arrival_s"];target=j["target_s"];shape=j["shape"]
        if type(arrival) not in (int,float) or type(target) not in (int,float) or not math.isfinite(arrival) or not math.isfinite(target) or arrival<0 or target<=0:raise ValueError("invalid trace timing")
        options={};starts={}
        for s in slots:
            p=s["p"].get(shape)
            if not p:continue
            start=max(arrival,s["until"]);starts[s["id"]]=start
            # p90 completion forecast includes existing reserved simulated run time.
            options[s["id"]]={**p,"p90_s":start-arrival+p["p90_s"]}
        if not options:unsupported+=1;continue
        if policy=="fastest":chosen=min(options,key=lambda k:(options[k]["p90_s"],k))
        else:chosen=choose(options,target)[0]
        s=next(x for x in slots if x["id"]==chosen);o=options[chosen];s["until"]=arrival+o["p90_s"]
        times.append(o["p90_s"]);met+=o["p90_s"]<=target
        attribution[chosen.split(":")[0]]=attribution.get(chosen.split(":")[0],0)+1
        if o["cost_yuan"] is None:unknown+=1
        else:total+=o["cost_yuan"]
    horizon=max(s["until"] for s in slots)-min(j["arrival_s"] for j in trace)
    horizon=max(0,horizon)
    # Full fleet cost over the replay horizon is separate from attributed busy cost.
    window_cost=None
    if billing_window is not None:
        if type(billing_window) not in (int,float) or not math.isfinite(billing_window) or billing_window<=0:raise ValueError("invalid billing window")
        if billing_window>=horizon and all(r>0 for r in costs.values()):window_cost=round(sum(costs.values())*billing_window/3600,6)
    return {"policy":policy,"gpu_slots":len(slots),"jobs":len(trace),"unsupported":unsupported,"target_met":met,"target_met_pct":round(100*met/len(trace),2),"estimated_p90_completion_s":round(sorted(times)[math.ceil(.9*len(times))-1],3) if times else None,"estimated_attributed_busy_cost_yuan":round(total,6),"jobs_unpriced":unknown,"estimated_full_fleet_cost_yuan":round(sum(costs.values())*horizon/3600,6) if all(r>0 for r in costs.values()) else None,"fixed_billing_window_s":billing_window,"estimated_fixed_window_fleet_cost_yuan":window_cost,"simulated_horizon_s":round(horizon,3),"job_assignment":attribution}
def compare(scenario):
    trace=scenario["trace"];out=[]
    for fleet in scenario["fleets"]:
        for policy in ("fastest","cost_sla"):
            out.append({"fleet":fleet["name"],**replay(fleet["devices"],trace,policy,scenario.get("billing_window_s"))})
    target=scenario.get("required_target_met_pct",99)
    if type(target) not in (float,int) or not 0<=target<=100:raise ValueError("invalid required target")
    eligible=[r for r in out if not r["unsupported"] and r["target_met_pct"]>=target and r["estimated_fixed_window_fleet_cost_yuan"] is not None]
    recommended=min(eligible,key=lambda r:(r["estimated_fixed_window_fleet_cost_yuan"],r["estimated_attributed_busy_cost_yuan"],r["gpu_slots"])) if eligible else None
    return {"required_target_met_pct":target,"lowest_estimated_fixed_window_cost_candidate":recommended,"source":scenario.get("source","operator supplied; not independently verified"),"results":out,"scope":"offline FIFO replay using empirical estimates or explicit hypothetical fixtures; not measured GPU results"}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("scenario");p.add_argument("--commercial-config");a=p.parse_args()
    if a.commercial_config:
        import time
        from compliance import Compliance
        c=Compliance.from_config(json.load(open(a.commercial_config)).get("license_policy"))
        if c.mode!="commercial" or not c.feature("capacity_recommendation",time.time()):p.error("commercial capacity recommendation requires feature review")
    print(json.dumps(compare(json.load(open(a.scenario))),indent=2,ensure_ascii=False))

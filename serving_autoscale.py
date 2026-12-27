"""Bounded autoscale recommendation from reviewed fresh engine queue observations.
Does not apply Kubernetes changes, admit jobs or activate router endpoints.
"""
import argparse,json,math,time
from serving_lifecycle import validate_state,scale_state,plan_service

def recommend(state,samples,policy,now=None):
    state=validate_state(state);spec=state["history"][-1]["spec"];n=spec["replicas"];now=time.time() if now is None else now
    need=lambda c,m: None if c else (_ for _ in ()).throw(ValueError(m))
    need(type(policy) is dict and set(policy)=={"min_replicas","max_replicas","queue_high","queue_low","consecutive","cooldown_s","last_scale_at"},"invalid scaling policy")
    integer=lambda v,a,b:type(v) is int and a<=v<=b
    lo,hi=policy["min_replicas"],policy["max_replicas"];need(integer(lo,1,len(spec["slots"])) and integer(hi,lo,len(spec["slots"])),"invalid reviewed capacity limits")
    need(integer(policy["queue_low"],0,100000) and integer(policy["queue_high"],policy["queue_low"]+1,1000000),"invalid queue thresholds")
    k=policy["consecutive"];need(integer(k,2,12) and integer(policy["cooldown_s"],30,3600),"invalid hysteresis")
    last=policy["last_scale_at"];need(type(last) in (int,float) and math.isfinite(last) and 0<=last<=now,"invalid cooldown clock")
    need(type(samples) is list and len(samples)<=128,"bounded observation series required")
    out={"current":n,"recommended":n,"automatic_apply":False,"scope":"advisory only","reason":"insufficient_fresh_observation","plan":None}
    if n<lo or n>hi:return {**out,"reason":"manual_review_required"}
    if now-last<policy["cooldown_s"]:return {**out,"reason":"cooldown"}
    if len(samples)<k:return out
    subset=samples[-k:];prev=0
    values=[]
    for s in subset:
        need(type(s) is dict and set(s)=={"observed_at","generation","healthy","running","waiting"},"invalid observation")
        ts=s["observed_at"]
        if type(ts) not in (int,float) or not math.isfinite(ts) or not prev<ts<=now or now-ts>120 or s["generation"]!=state["generation"]:return out
        if prev and ts-prev<5:return out
        prev=ts
        if s["healthy"]!=n or not integer(s["running"],0,1000000) or not integer(s["waiting"],0,1000000):return {**out,"reason":"unhealthy_or_unknown_queue"}
        values.append(s)
    if all(s["waiting"]>=policy["queue_high"] for s in values) and n<hi:target=n+1;reason="sustained_queue"
    elif all(s["waiting"]<=policy["queue_low"] and s["running"]==0 for s in values) and n>max(lo,spec["min_available"]):target=n-1;reason="sustained_idle"
    else:return {**out,"reason":"hold"}
    desired=scale_state(state,target,min(spec["min_available"],target))
    plan=plan_service(desired["history"][-1]["spec"],spec)
    return {**out,"recommended":target,"reason":reason,"plan":plan,"desired_state":desired}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--state",required=True);p.add_argument("--samples",required=True);p.add_argument("--policy",required=True);a=p.parse_args()
    def read(path):
        with open(path,"rb") as f:
            data=f.read(4*1024*1024+1)
        if len(data)>4*1024*1024:raise ValueError("input exceeds bound")
        return json.loads(data)
    try:print(json.dumps(recommend(read(a.state),read(a.samples),read(a.policy)),indent=2))
    except (OSError,ValueError,KeyError,TypeError) as e:p.error(str(e))
if __name__=="__main__":main()

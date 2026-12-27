"""Physical slot count only; does not model throughput or actual failure probability."""
import argparse,json,collections
def plan(worker_descriptors,requirements):
    groups=collections.defaultdict(list)
    for w in worker_descriptors:
        if w.get("backend") in ("cuda","vllm"):groups[(w["profile"],w.get("trust_domain",""))].append(w)
    result=[]
    for req in requirements:
        profile=req["profile"];domain=req.get("trust_domain","");want=req["required_slots"]
        if type(want) is not int or want<1:raise ValueError("positive required slot count")
        group=groups[profile,domain];n=len(group)
        failures={}
        for label in ("node","rack","power_domain"):
            counts=collections.Counter(w.get(label) for w in group)
            if not counts or None in counts or "" in counts:failures[label]={"largest_loss":None,"remaining":None,"target_satisfied":None}
            else:
                worst=max(counts.values())
                failures[label]={"largest_loss":worst,"remaining":n-worst,"target_satisfied":n-worst>=want,"extra_slots_at_same_largest_failure":max(0,want+worst-n)}
        failures["one_gpu"]={"largest_loss":min(n,1),"remaining":max(0,n-1),"target_satisfied":n-1>=want,"extra_slots":max(0,want+1-n)}
        result.append({"profile":profile,"trust_domain":domain,"installed_slots":n,"required_slots":want,"normal_target_satisfied":n>=want,"single_domain_failure":failures})
    return result
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--config",required=True);p.add_argument("--target",type=int,default=128);p.add_argument("--profile",default="matmul");p.add_argument("--domain",default="");a=p.parse_args()
    c=json.load(open(a.config));print(json.dumps(plan(c["workers"].values(),[{"profile":a.profile,"trust_domain":a.domain,"required_slots":a.target}]),indent=2))

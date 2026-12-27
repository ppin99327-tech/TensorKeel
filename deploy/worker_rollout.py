"""Generate one single-Worker image change from current explicit Helm values.

Read-only plan; never calls kubectl/Helm or modifies a cluster.
Commercial reviewed image policy is deliberately not adjustable here.
"""
import argparse,copy,hashlib,json,re
from pathlib import Path
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
def digest(v):return hashlib.sha256(canonical(v)).hexdigest()
def classify(values):
    if not isinstance(values,dict) or set(values)!={"objects"} or not isinstance(values["objects"],list):raise ValueError("explicit generated values required")
    objects=values["objects"];index={};workers={};namespaces=set();config=None
    for x in objects:
        md=x["metadata"];key=(x["apiVersion"],x["kind"],md["name"],md["namespace"])
        if key in index:raise ValueError("duplicate rendered resource")
        index[key]=x;namespaces.add(md["namespace"])
        if x["kind"]=="ConfigMap" and md["name"]=="gf-config":
            if config is not None:raise ValueError("multiple GF config objects")
            config=json.loads(x["data"]["config.json"])
        if x["kind"]=="Deployment":
            spec=x["spec"];labels=spec["template"]["metadata"]["labels"]
            if labels.get("app")=="gf-worker":
                wid=labels.get("worker")
                if (not isinstance(wid,str) or md["name"]!="gf-"+wid or wid in workers or spec["replicas"]!=1 or spec["strategy"]!={"type":"Recreate"}
                    or spec["selector"].get("matchLabels")!=labels or len(spec["template"]["spec"]["containers"])!=1 or spec["template"]["spec"]["containers"][0]["name"]!="worker"):
                    raise ValueError("worker deployment is not a unique single-replica Recreate slot")
                workers[wid]=key
    if len(namespaces)!=1 or config is None or not workers or config.get("simulation_only") or (config.get("license_policy") or {}).get("mode","development")!="development":
        raise ValueError("only reviewed development values in one namespace can be staged")
    if set(config["workers"])!=set(workers):raise ValueError("worker inventory and deployments differ")
    return index,workers,config
def plan(current,target,worker,allow_test_tags=False):
    c,workers,cfg=classify(current);n,next_workers,next_cfg=classify(target)
    if c.keys()!=n.keys() or workers!=next_workers or cfg!=next_cfg or worker not in workers:
        raise ValueError("resource/inventory/config changes require coordinated migration")
    changes={}
    for key,old in c.items():
        new=n[key]
        if old==new:continue
        if key not in workers.values():raise ValueError("non-worker resources may not change")
        a=copy.deepcopy(old);b=copy.deepcopy(new)
        ca=a["spec"]["template"]["spec"]["containers"][0];cb=b["spec"]["template"]["spec"]["containers"][0]
        oi=ca.pop("image");ni=cb.pop("image")
        if a!=b or oi==ni:raise ValueError("only the worker image field may change")
        for image in (oi,ni):
            if not isinstance(image,str) or not (re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}",image) or (allow_test_tags and re.fullmatch(r"gpu-fabric:[a-z0-9-]+",image))):
                raise ValueError("both old and new images must be immutable digests (private disposable test tags only by opt-in)")
        changes[key]=(oi,ni)
    k=workers[worker]
    if k not in changes:raise ValueError("selected worker has no image change")
    result=copy.deepcopy(current)
    out,_,_=classify(result)
    out[k]["spec"]["template"]["spec"]["containers"][0]["image"]=changes[k][1]
    # Backout is exact original values for this individual stage.
    return {"worker":worker,"from":changes[k][0],"to":changes[k][1],"current_sha256":digest(current),
            "stage_sha256":digest(result),"target_sha256":digest(target),"values":result,"rollback":copy.deepcopy(current)}
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--current",required=True);p.add_argument("--target",required=True)
    p.add_argument("--worker",required=True);p.add_argument("--stage",required=True);p.add_argument("--rollback",required=True)
    a=p.parse_args();result=plan(json.loads(Path(a.current).read_text()),json.loads(Path(a.target).read_text()),a.worker)
    # Never overwrite existing files.
    for name,key in ((a.stage,"values"),(a.rollback,"rollback")):
        with open(name,"x") as f:json.dump(result.pop(key),f,indent=2)
    print(json.dumps(result,indent=2))
if __name__=="__main__":main()

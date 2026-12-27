"""Enterprise readiness configuration review; no live hardware or credentials accessed."""
import argparse,json,collections
from resilience_plan import plan
def check(config,target):
    workers=config.get("workers",{});tenants=config.get("tenants",{});gpu=[w for w in workers.values() if w.get("backend") in ("cuda","vllm")]
    results=[]
    def add(name,ok,detail):results.append({"check":name,"configuration":("configured" if ok else "needs_attention"),"detail":detail,"runtime_verified":False})
    lp=config.get("license_policy") or {}
    add("commercial signed-review configuration",lp.get("mode")=="commercial" and all(lp.get(k) for k in ("market","manifest_path","signature_path","public_key_sha256","hub_sbom_path","worker_sbom_path")),"requires signature verification and full-image SBOM gates; configuration does not prove a license")
    add("production inventory",bool(gpu) and not config.get("simulation_only"),"synthetic inventory must never start production")
    add("GPU fleet size",len(gpu)>=target,f"{len(gpu)} GPU slots; requested normal capacity {target}")
    add("fault-domain labels",bool(gpu) and all(w.get("rack") and w.get("power_domain") for w in gpu),"explicit rack and independent power-feed labels required; never infer from hostname")
    profiles={(w.get("profile"),w.get("trust_domain","")) for w in gpu}
    requirements=config.get("capacity_targets") or ([{"profile":next(iter(profiles))[0],"trust_domain":next(iter(profiles))[1],"required_slots":target}] if len(profiles)==1 else [])
    add("per-service capacity targets",bool(requirements),"define required surviving slots explicitly for each distinct profile and trust domain")
    resilience=plan(gpu,requirements)
    add("N+1 target per service pool",bool(resilience) and all(v["single_domain_failure"]["node"]["target_satisfied"] is True for v in resilience),"planning estimate only; set per-service required slot target instead of assuming all GPUs interchangeable")
    add("external result storage",bool(config.get("result_storage")),"separate immutable result backend; verify real storage redundancy, access policy and capacity")
    add("named operations credentials",bool(config.get("operator_keys")),"viewer/operator separation; live SSO and rotation remain separate implementation")
    obs=config.get("hardware_observers",{});covered=set().union(*(set(o.get("scopes",{}).get("node",[])) for o in obs.values())) if obs else set()
    add("independent node observers",bool(gpu) and all(w["node"] in covered for w in gpu),"node signals must come from an approved independent observer; GPU and power domains require additional scoped authorization")
    add("vLLM trust domains",all(w.get("trust_domain") for w in gpu if w["backend"]=="vllm"),"one explicitly assigned trusted model-engine domain; data/cache isolation needs actual verification")
    add("versioned performance calibration",bool(gpu) and all(w.get("engine_revision","unversioned")!="unversioned" for w in gpu),"pin immutable model/runtime version; run actual benchmark")
    add("tenant governance",bool(tenants) and all(t.get("organization") for t in tenants.values()),"define organization limits, project credentials and SLA")
    mandatory=[{"check":x,"configuration":"requires_live_verification","runtime_verified":False} for x in ["real GPU/driver/engine SKU matrix","K8s node/device isolation and topology","PostgreSQL failover and PITR","storage replication and credential rotation","cross-site fencing RPO/RTO drill","TLS/mTLS and SSO","load/soak/security tests","backup retention and legal/FTO"]]
    return {"target_normal_gpu_slots":target,"checks":results+mandatory,"resilience_plan":resilience,"verdict":"configuration review only, NOT production certification"}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--config",required=True);p.add_argument("--target",type=int,default=128);a=p.parse_args();print(json.dumps(check(json.load(open(a.config)),a.target),indent=2))

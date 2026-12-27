"""Internal auxiliary OCI review gate. Read-only; does not authorize runtime execution.

A signed reference is not a legal opinion. Actual scans, device acceptance,
upstream license/redistribution rights and target-market FTO remain independent.
"""
import argparse,json,time
from compliance import Compliance,evidence,image_ref,hash_value,read_limited,strict_json
from release_gate import check_bom

ROLES=("cuda-worker","vllm-serving","sglang-serving","llama-cpp-serving","distributed-nccl")
def verify_auxiliary(config,boms,*,required,now=None):
    now=time.time() if now is None else now
    c=Compliance.from_config(config.get("license_policy"),now)
    if c.mode!="commercial":raise ValueError("signed commercial review required")
    if (not isinstance(required,(list,tuple)) or not required or len(required)>len(ROLES)
        or any(type(x) is not str or x not in ROLES for x in required) or len(set(required))!=len(required)
        or not isinstance(boms,dict) or set(boms)!=set(required)):
        raise ValueError("explicit unique role and SBOM coverage required")
    rec=c.manifest.get("auxiliary_images")
    if not isinstance(rec,dict) or len(rec)>len(ROLES) or any(k not in ROLES for k in rec):
        raise ValueError("signed auxiliary image review absent or invalid")
    out={}
    for role in required:
        e=rec.get(role)
        if not isinstance(e,dict) or set(e)!={"image","sbom_sha256","runtime_review","distribution_review","patent_review"}:
            raise ValueError("role-specific signed auxiliary review required: "+role)
        if not image_ref(e["image"]) or not hash_value(e["sbom_sha256"]):
            raise ValueError("role-specific immutable image and SBOM required")
        for n in ("runtime_review","distribution_review","patent_review"):
            if not evidence(e[n],now):raise ValueError("role-specific review absent or expired: "+role+" "+n)
        out[role]=check_bom(boms[role],e["sbom_sha256"],e["image"],c.manifest.get("component_approvals"),now)
    return {"scope":"INTERNAL_SIGNED_AUXILIARY_IMAGE_REVIEW_ONLY","market":c.market,"review_id":c.manifest["review_id"],
            "roles":out,"internal_review_passed":True,"runtime_enabled":False,"legal_clearance_verified":False,
            "physical_acceptance_verified":False}
def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--config",required=True);p.add_argument("--required-role",action="append",choices=ROLES,required=True)
    p.add_argument("--sbom",action="append",required=True,metavar="ROLE=FILE");a=p.parse_args(argv);paths={}
    try:
        for item in a.sbom:
            role,sep,path=item.partition("=")
            if not sep or role in paths or not path:raise ValueError("unique role=path required")
            paths[role]=path
        v=verify_auxiliary(strict_json(read_limited(a.config,1024*1024)),paths,required=a.required_role)
        print(json.dumps(v,indent=2));return 0
    except (OSError,ValueError,KeyError) as e:p.exit(2,"auxiliary review refused: "+str(e)+"\n")
if __name__=="__main__":raise SystemExit(main())

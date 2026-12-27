"""Verify the signed reviewer decision and exact full-image SBOM hashes.
The SBOM provenance must be supplied by a trusted image scanner/operator.
"""
import argparse,json,time
from compliance import Compliance,sha,read_limited,strict_json,evidence
PERMISSIVE={"Apache-2.0","MIT","BSD-2-Clause","BSD-3-Clause","ISC","PostgreSQL","PSF-2.0","Zlib","Unicode-DFS-2016","Unicode-3.0","BSL-1.0"}
def check_bom(file,expected,expected_image,approvals=None,now=None):
    raw=read_limited(file,64*1024*1024)
    if sha(raw)!=expected:raise ValueError("SBOM hash differs from approved review")
    data=strict_json(raw)
    if data.get("bomFormat")!="CycloneDX":raise ValueError("CycloneDX format required")
    if any(p.get("name")=="gpu-fabric:scope" and p.get("value")=="python-environment-only" for p in data.get("metadata",{}).get("properties",[])):raise ValueError("Python inventory is not a full image SBOM")
    # Require scanner/operator metadata binding to exact immutable image.
    root=data.get("metadata",{}).get("component",{})
    props={p.get("name"):p.get("value") for p in data.get("metadata",{}).get("properties",[])}
    if props.get("gpu-fabric:scope")!="full-oci-image" or props.get("gpu-fabric:image-ref")!=expected_image or root.get("type")!="container":raise ValueError("full OCI SBOM must be bound to reviewed image")
    components=data.get("components",[])
    if not isinstance(components,list) or not components:raise ValueError("missing image components")
    approvals=approvals or {};now=time.time() if now is None else now
    total=0;manual=0
    def walk(cs,depth=0):
        nonlocal total,manual
        if depth>20 or not isinstance(cs,list):raise ValueError("invalid SBOM nesting")
        for c in cs:
            total+=1
            if total>100000 or not isinstance(c,dict) or not c.get("name") or not c.get("version"):raise ValueError("SBOM component identity missing")
            key=c.get("purl") or c["name"]+"@"+c["version"];ls=c.get("licenses")
            if not isinstance(ls,list) or not ls:raise ValueError("missing component license: "+key)
            declared=[]
            for l in ls:
                val=l.get("expression") or l.get("license",{}).get("id") or l.get("license",{}).get("name")
                if not isinstance(val,str) or not val.strip() or val.upper() in ("NOASSERTION","UNKNOWN","NONE"):raise ValueError("unknown component license: "+key)
                declared.append(val)
            if any(v not in PERMISSIVE for v in declared):
                if not evidence(approvals.get(key),now):raise ValueError("component requires explicit review: "+key)
                manual+=1
            if "components" in c:walk(c["components"],depth+1)
    walk(components)
    return {"components":total,"explicit_review_components":manual,"image":expected_image,"sha256":expected}
def gate(config,hub_bom,worker_bom):
    c=Compliance.from_config(config.get("license_policy"))
    if c.mode!="commercial":raise ValueError("development mode is not a commercial release")
    return {"review_id":c.manifest["review_id"],"hub":check_bom(hub_bom,c.manifest["hub_sbom_sha256"],c.manifest["hub_image"],c.manifest.get("component_approvals")),"worker":check_bom(worker_bom,c.manifest["worker_sbom_sha256"],c.manifest["worker_image"],c.manifest.get("component_approvals")),"internal_gate_passed":True,"legal_clearance_verified":False}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--config",required=True);p.add_argument("--hub-sbom",required=True);p.add_argument("--worker-sbom",required=True);a=p.parse_args()
    print(json.dumps(gate(json.load(open(a.config)),a.hub_sbom,a.worker_sbom),indent=2))

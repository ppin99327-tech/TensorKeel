"""Summarize actual scanner outputs, preserving raw CycloneDX and scan evidence.

Report-only: no legal approval and no automatic suppression of any finding.
Docker local config digest is not a repository manifest digest.
"""
import argparse, base64, collections, gzip, hashlib, json, os, sys
from pathlib import Path
from gpu_image_lab import check_scan
from gpu_image_delivery import norm

SEVERITIES={"critical","high","medium","low","negligible","unknown"}

def vulnerability_gate(matches):
    # Fail closed if the scanner gives missing or unrecognized severity.
    if not isinstance(matches,list):
        raise ValueError("missing vulnerability matches")
    blocked = []
    for m in matches:
        v=m.get("vulnerability",{})
        severity=str(v.get("severity","unknown")).lower()
        if severity not in SEVERITIES or severity in {"critical","high","unknown"}:
            blocked.append(v.get("id","MISSING-ID"))
    return {"blocked":bool(blocked),"blocking_matches":len(blocked),"commercial_review_still_required":True}

def qualify_inventory(syft,cdx,grype,db,image_id,modules,now=None):
    # Reuse the strict OCI binding/freshness gate for CPU runtime inventory.
    # Every pip-installed package must occur in the actual native SBOM.
    if not isinstance(modules,list) or not modules:raise ValueError("missing installed Python inventory")
    runtime={}
    for package in modules:
        if not isinstance(package,dict) or not isinstance(package.get("name"),str) or not isinstance(package.get("version"),str):
            raise ValueError("invalid installed Python package")
        key=norm(package["name"])
        if key in runtime:raise ValueError("duplicate installed Python package")
        runtime[key]=package["version"]
    return check_scan(syft,cdx,grype,db,image_id,{"packages":runtime},now)

def verify_hosted_binding(native,cdx,scan,db,image_id):
    """Require actual pinned-tool outputs to name precisely the same image/DB.
    Older fixture/evidence helpers did not emit these fields; hosted runs use
    this additional check explicitly rather than upgrading historical proof.
    """
    source=scan.get("source",{})
    if source.get("type")!="image" or source.get("target",{}).get("imageID")!=image_id:
        raise ValueError("Grype evidence not bound to exact OCI image")
    if native.get("source",{}).get("metadata",{}).get("imageID")!=image_id:
        raise ValueError("Syft evidence not bound to exact OCI image")
    component=cdx.get("metadata",{}).get("component",{})
    if component.get("type")!="container" or component.get("name")!="sha256" or component.get("version")!=image_id.removeprefix("sha256:"):
        raise ValueError("CycloneDX container identity mismatch")
    desc=scan.get("descriptor",{})
    actual=desc.get("db",{}).get("status",{})
    if actual.get("valid") is not True or actual.get("built")!=db.get("built") or actual.get("schemaVersion")!=db.get("schemaVersion") or not actual.get("schemaVersion"):
        raise ValueError("Grype advisory DB differs from reviewed status")
    config=desc.get("configuration",{})
    if config.get("only-fixed") is not False or config.get("only-notfixed") is not False or config.get("ignore-wontfix") not in ("",False,None) or config.get("exclude") or config.get("vex-documents") or config.get("vex-add"):
        raise ValueError("unexpected scanner filter/suppression configuration")
    if scan.get("ignoredMatches"):
        raise ValueError("ignored vulnerability match not allowed")
    return {"grype_image_id_matches":True,"cyclonedx_image_id_matches":True,"grype_database_matches":True}


def emit_raw(variant,name,data):
    # Raw scanner evidence is printed in bounded chunks for recovery from the
    # authorized private job log. Never publish or send this to a scanner API.
    if len(data)>128*1024*1024:raise ValueError("scanner output too large")
    encoded=base64.b64encode(gzip.compress(data,mtime=0)).decode()
    chunks=[encoded[i:i+3500] for i in range(0,len(encoded),3500)]
    if len(chunks)>8192:raise ValueError("compressed evidence exceeds private log budget")
    for i,chunk in enumerate(chunks):
        print(f"AUDIT_RAW {variant} {name} {i+1}/{len(chunks)} {chunk}")

def main(work, variant, image_id, require_source_binding=False):
    work=Path(work)
    cdx=(work/f"{variant}.cdx.json").read_bytes()
    raw_syft=(work/f"{variant}.syft.json").read_bytes()
    syft=json.loads(raw_syft)
    raw_grype=(work/f"{variant}.grype.json").read_bytes()
    grype=json.loads(raw_grype)
    modules=json.loads((work/f"{variant}-pip.json").read_bytes())
    db=json.loads((work/"db.json").read_bytes())
    decoded_cdx=json.loads(cdx)
    # Emit all three raw artifacts before qualification, even if invalid or
    # blocked. Hashes below bind each recovered byte stream to its summary.
    if os.environ.get("GF_IMAGE_AUDIT_LOG_RAW","1")!="0":
        for name,data in (("cdx",cdx),("syft",raw_syft),("grype",raw_grype)):emit_raw(variant,name,data)
    qualification=qualify_inventory(syft,decoded_cdx,grype,db,image_id,modules)
    if require_source_binding:qualification.update(verify_hosted_binding(syft,decoded_cdx,grype,db,image_id))
    components=decoded_cdx["components"]
    names=collections.Counter(x.get("type","NONE") for x in syft["artifacts"])
    print("AUDIT_SUMMARY "+json.dumps({"variant":variant,"local_image_config_id":image_id,"components":len(components),"catalog_types":dict(names),
        "cdx_sha256":hashlib.sha256(cdx).hexdigest(),"syft_sha256":hashlib.sha256(raw_syft).hexdigest(),"grype_sha256":hashlib.sha256(raw_grype).hexdigest(),
        "severity":dict(collections.Counter(str(m.get("vulnerability",{}).get("severity","unknown")) for m in grype["matches"])),
        "matches":len(grype["matches"]),"cdx_component_types":dict(collections.Counter(c.get("type","NONE") for c in components)),
        "cdx_missing_licenses":sum(not c.get("licenses") for c in components),"package_missing_licenses":sum(not c.get("licenses") for c in syft["artifacts"]),
        "db":db,"pip":modules,"qualification":qualification},separators=(",",":")))
    print("AUDIT_LICENSES "+json.dumps({"variant":variant,"packages":[{"name":c["name"],"version":c.get("version"),"purl":c.get("purl"),"licenses":c.get("licenses",[])} for c in syft["artifacts"]]},separators=(",",":")))
    for m in grype["matches"]:
        v,a=m.get("vulnerability",{}),m.get("artifact",{})
        print("AUDIT_MATCH "+json.dumps({"variant":variant,"id":v.get("id","MISSING-ID"),"severity":str(v.get("severity","unknown")),"package":a.get("name"),"installed":a.get("version"),"type":a.get("type"),"fix":v.get("fix",{}),"datasource":v.get("dataSource")},separators=(",",":")))
    gate=vulnerability_gate(grype["matches"])
    if gate["blocked"]==qualification["engineering_scan_passed"]:raise ValueError("scan gates disagree")
    print("AUDIT_GATE "+json.dumps({"variant":variant,**gate}))
    (work/f"{variant}.gate.json").write_text(json.dumps(gate))
    return gate
if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work");parser.add_argument("variant");parser.add_argument("image_id")
    parser.add_argument("--require-source-binding",action="store_true")
    args=parser.parse_args()
    main(args.work,args.variant,args.image_id,args.require_source_binding)

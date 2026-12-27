"""Verify recovered private-run scan inventory and advisory count consistency.
Not a signature, image provenance, or legal-release approval.
"""
import argparse,base64,collections,gzip,hashlib,io,json,re
from pathlib import Path

def verify(root,stem):
    root=Path(root)
    run=json.loads((root/f"{stem}-summary.json").read_text())
    rows=[json.loads(x) for x in (root/f"{stem}-matches.jsonl").read_text().splitlines() if x]
    variants={s["variant"] for s in run["summary"]}
    if len(variants)!=len(run["summary"]) or {r["variant"] for r in rows}-variants:raise ValueError("unexpected variant")
    result={}
    for s in run["summary"]:
        v=s["variant"]
        if not v.replace("-","").isalnum():raise ValueError("unsafe variant")
        p=root/f"{stem}-{v}.cdx.json";raw=p.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=s["cdx_sha256"]:raise ValueError("CDX checksum mismatch")
        if len(json.loads(raw)["components"])!=s["components"]:raise ValueError("CDX count mismatch")
        a=[i for i in rows if i["variant"]==v]
        if len(a)!=s["matches"] or dict(collections.Counter(x["severity"] for x in a))!=s["severity"]:
            raise ValueError("advisory count mismatch")
        result[v]={"components":s["components"],"matches":len(a),"sha256":s["cdx_sha256"]}
        # Current release scans preserve complete native and Grype JSON as
        # well. Historical CDX-only evidence stays explicitly CDX-only.
        if "syft_sha256" in s:
            native=(root/f"{stem}-{v}.syft.json").read_bytes()
            scan=(root/f"{stem}-{v}.grype.json").read_bytes()
            if hashlib.sha256(native).hexdigest()!=s["syft_sha256"] or hashlib.sha256(scan).hexdigest()!=s["grype_sha256"]:
                raise ValueError("native SBOM or vulnerability scan checksum mismatch")
            n,g=json.loads(native),json.loads(scan)
            if n.get("source",{}).get("metadata",{}).get("imageID")!=s["local_image_config_id"]:
                raise ValueError("native SBOM image identity mismatch")
            if len(g["matches"])!=s["matches"] or g.get("ignoredMatches"):
                raise ValueError("native advisory rows incomplete or ignored")
            if dict(collections.Counter(str(m.get("vulnerability",{}).get("severity","unknown")) for m in g["matches"]))!=s["severity"]:
                raise ValueError("native advisory severity mismatch")
            result[v]["native_and_grype_verified"]=True
        else:result[v]["native_and_grype_verified"]=False
    return {"run":run.get("run"),"all_evidence_consistent":True,"variants":result}
def recover(log,root,stem):
    """Reassemble only explicitly marked evidence from an authorized CI log."""
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}",stem):raise ValueError("unsafe evidence stem")
    root=Path(root);root.mkdir(parents=False,exist_ok=False)
    summary=[];matches=[];gates=[];chunks={}
    for line in Path(log).read_text().splitlines():
        for marker,dest in (("AUDIT_SUMMARY ",summary),("AUDIT_MATCH ",matches),("AUDIT_GATE ",gates)):
            if marker in line:
                value=line.split(marker,1)[1].strip()
                if value.startswith("{"):dest.append(json.loads(value))
                break
        else:
            if "AUDIT_RAW " not in line:continue
            value=line.split("AUDIT_RAW ",1)[1].strip()
            got=re.fullmatch(r"([a-z0-9-]+) (cdx|syft|grype) (\d+)/(\d+) ([A-Za-z0-9+/=]+)",value)
            if not got:continue
            variant,kind,index,total,data=got.groups();index,total=int(index),int(total)
            if not 1<=index<=total<=8192 or len(data)>3500:raise ValueError("invalid evidence chunk")
            expected,parts=chunks.setdefault((variant,kind),(total,{}))
            if expected!=total or index in parts:raise ValueError("duplicate/inconsistent evidence chunks")
            parts[index]=data
    variants={row["variant"] for row in summary}
    if not summary or len(summary)!=len(variants) or {row["variant"] for row in gates}!=variants or len(gates)!=len(variants):
        raise ValueError("incomplete audit summaries or gates; do not certify this run")
    expected={(row["variant"],kind) for row in summary for kind in (("cdx","syft","grype") if "syft_sha256" in row else ("cdx",))}
    if set(chunks)!=expected:raise ValueError("incomplete or unexpected raw audit streams")
    for (variant,kind),(total,parts) in chunks.items():
        if len(parts)!=total:raise ValueError("missing raw evidence chunks")
        encoded="".join(parts[i] for i in range(1,total+1))
        compressed=base64.b64decode(encoded,validate=True)
        with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as f:raw=f.read(128*1024*1024+1)
        if len(raw)>128*1024*1024:raise ValueError("oversized decompressed evidence")
        (root/f"{stem}-{variant}.{kind}.json").write_bytes(raw)
    (root/f"{stem}-summary.json").write_text(json.dumps({"summary":summary,"gates":gates},indent=2)+"\n")
    (root/f"{stem}-matches.jsonl").write_text("".join(json.dumps(m)+"\n" for m in matches))
    result=verify(root,stem)
    result["gate_results"]={row["variant"]:row["blocked"] for row in gates}
    result["engineering_all_clear"]=all(not row["blocked"] for row in gates)
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",default="evidence/supply-chain");p.add_argument("--stem",required=True);p.add_argument("--recover-log")
    a=p.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}",a.stem):p.error("unsafe evidence stem")
    print(json.dumps(recover(a.recover_log,a.root,a.stem) if a.recover_log else verify(a.root,a.stem),indent=2))

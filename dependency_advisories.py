"""Bounded public exact-version PyPI metadata and hash check; not an OCI scan."""
import argparse,concurrent.futures,datetime,hashlib,json,re,urllib.request,urllib.parse
from pathlib import Path
ROOT=Path(__file__).resolve().parent
LINE=re.compile(r'([A-Za-z0-9_.-]+)==([A-Za-z0-9_.+-]+)((?: --hash=sha256:[0-9a-f]{64})+)')
def lock_inventory(root=ROOT):
    pairs={}
    for f in sorted(Path(root).glob("requirements-*.lock")):
        for line in f.read_text().splitlines():
            if not line.strip() or line.lstrip().startswith("#"):continue
            m=LINE.fullmatch(line.strip())
            if not m:raise ValueError("unsupported lock line")
            key=(re.sub(r'[-_.]+','-',m[1]).lower(),m[2])
            pair=pairs.setdefault(key,{"files":set(),"hashes":set()})
            pair["files"].add(f.name);pair["hashes"].update(re.findall(r"sha256:([0-9a-f]{64})",m[3]))
    if not pairs or len(pairs)>128:raise ValueError("bounded lock inventory required")
    return pairs
def fetch(name,version):
    url="https://pypi.org/pypi/"+urllib.parse.quote(name,safe="")+"/"+urllib.parse.quote(version,safe="")+"/json"
    with urllib.request.urlopen(urllib.request.Request(url,headers={"Accept":"application/json"}),timeout=20) as r:
        if urllib.parse.urlsplit(r.geturl()).hostname!="pypi.org":raise ValueError("unexpected metadata origin")
        raw=r.read(8*1024*1024+1)
    if len(raw)>8*1024*1024:raise ValueError("oversized public response")
    return json.loads(raw)
def exact(name,version,record,get=fetch):
    result={"name":name,"version":version,"locks":sorted(record["files"])}
    try:
        d=get(name,version)
        if d["info"]["version"]!=version or not isinstance(d["vulnerabilities"],list):raise ValueError("version/advisory metadata mismatch")
        published={f.get("digests",{}).get("sha256") for f in d["urls"] if not f.get("yanked")}
        result.update(metadata_checked=True,locked_hashes_available=record["hashes"]<=published,
                      active_advisories=[{"id":v["id"],"aliases":v.get("aliases",[]),"fixed_in":v.get("fixed_in",[]),"source":v.get("link")} for v in d["vulnerabilities"] if not v.get("withdrawn")],
                      license_expression=d["info"].get("license_expression"))
    except Exception as e:result.update(metadata_checked=False,locked_hashes_available=False,error=type(e).__name__)
    return result
def scan(root=ROOT,get=fetch):
    inventory=lock_inventory(root)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        rows=list(pool.map(lambda item:exact(*item[0],item[1],get=get),sorted(inventory.items())))
    summary={"total":len(rows),"metadata_checked":sum(x["metadata_checked"] for x in rows),
             "hash_check_passed":sum(x["locked_hashes_available"] for x in rows),
             "active_advisories":sum(len(x.get("active_advisories",[])) for x in rows)}
    return {"scope":"PUBLIC_EXACT_PYPI_LOCK_METADATA_ONLY","timestamp":datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "lock_hashes":{f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(Path(root).glob("requirements-*.lock"))},"summary":summary,
            "passed":summary["total"]==summary["hash_check_passed"]==summary["metadata_checked"] and not summary["active_advisories"],
            "oci_image_scanned":False,"commercial_approval":False,"packages":rows}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check-public",action="store_true");a=p.parse_args()
    if not a.check_public:p.error("explicit public metadata fetch required")
    r=scan();print(json.dumps(r,indent=2));raise SystemExit(0 if r["passed"] else 2)

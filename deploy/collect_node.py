"""Read-only host inventory for operator review. Run on a GPU host, not a worker Pod."""
import argparse,csv,json,re,subprocess,uuid
def parse(out,node):
    if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?",node):raise ValueError("supply Kubernetes hostname label")
    devices=[];seen=set()
    for r in csv.reader(out.splitlines(),skipinitialspace=True):
        if len(r)!=4:raise ValueError("invalid GPU report")
        uid,model,total,mig=[x.strip() for x in r]
        if not re.fullmatch(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}",uid):raise ValueError("invalid physical GPU UUID")
        uid="GPU-"+str(uuid.UUID(uid[4:]))
        if uid in seen or mig.lower() not in ("disabled","n/a","[n/a]","not supported","[not supported]"):raise ValueError("duplicate GPU or MIG not disabled")
        if int(total)<=0:raise ValueError("missing VRAM")
        seen.add(uid);devices.append(dict(uuid=uid,model=model,total_mib=int(total),mig=mig))
    if not devices:raise ValueError("no GPUs discovered")
    return {"node":node,"uuids":[d["uuid"] for d in devices],"observed":devices}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--node",required=True);a=p.parse_args()
    out=subprocess.run(["nvidia-smi","--query-gpu=uuid,name,memory.total,mig.mode.current","--format=csv,noheader,nounits"],text=True,capture_output=True,check=True,timeout=10)
    print(json.dumps(parse(out.stdout,a.node),indent=2))

"""Operator-run GPU acceptance harness. No automatic fault injection, no cluster writes.
Default read-only inventory cross-check; job submissions require explicit isolated-test attestation.
Reported hardware observations are not independent authentication or legal clearance.
"""
import argparse,collections,concurrent.futures,json,math,os,re,ssl,sys,time,uuid,urllib.request,threading
from pathlib import Path
from urllib.parse import urlsplit
from worker import NoRedirect

def inventory_gate(summary,inventory,expected):
    if type(expected) is not int or not 1<=expected<=128:raise ValueError("expected cards must be 1..128")
    if inventory.get("simulation_only"):raise ValueError("simulation inventory prohibited")
    mig_off={"disabled","n/a","[n/a]","not supported","[not supported]"}
    supplied={};nodes=set()
    for node in inventory["nodes"]:
        n=node.get("node")
        if not isinstance(n,str) or not n or n in nodes:raise ValueError("missing/duplicate approved host")
        nodes.add(n)
        for device in node["observed"]:
            uid=str(device.get("uuid","")).lower()
            if uid in supplied or not re.fullmatch(r"gpu-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}",uid):raise ValueError("invalid/duplicate approved physical UUID")
            if str(device.get("mig","")).lower() not in mig_off:raise ValueError("MIG is not disabled")
            model,total=device.get("model"),device.get("total_mib")
            if not isinstance(model,str) or not model or type(total) is not int or total<=0:raise ValueError("invalid approved device model/VRAM")
            supplied[uid]=(n,model,total)
    if len(supplied)!=expected:raise ValueError("approved inventory count differs from expected")
    observed={};worker_ids=set();models=collections.Counter();errors=[]
    for w in summary["workers"]:
        uid=str(w.get("physical_id","")).lower();m=w.get("telemetry") or {}
        wid=w.get("id")
        if not isinstance(wid,str) or not wid or wid in worker_ids:errors.append("missing/duplicate worker ID");continue
        worker_ids.add(wid)
        if uid in observed:errors.append("duplicate worker GPU UUID");continue
        observed[uid]=wid
        v=supplied.get(uid);total=m.get("total_mib")
        if not v or type(total) is not int or (w.get("node"),m.get("model"),total)!=v:errors.append("inventory mismatch: "+wid)
        age=w.get("telemetry_age_s");capacity=w.get("capacity_bytes")
        if w.get("backend")!="cuda" or w.get("profile")!="matmul" or w.get("state")!="ready" or type(capacity) is not int or capacity<=0 or w.get("drained") or w.get("block_reason") or type(age) not in (int,float) or not math.isfinite(age) or not 0<=age<=15:errors.append("worker not fresh/ready CUDA matmul: "+wid)
        if re.search("simulat|fixture|demo",str(m.get("driver",""))+" "+str(m.get("model","")),re.I) or not m.get("driver") or str(m.get("uuid","")).lower()!=uid or str(m.get("mig","")).lower() not in mig_off:errors.append("invalid/synthetic/MIG telemetry: "+wid)
        models[str(m.get("model","unknown"))]+=1
    if set(supplied)!=set(observed) or len(observed)!=expected or len(worker_ids)!=expected:errors.append("registered GPU coverage differs")
    return {"eligible":not errors,"expected_cards":expected,"observed_cards":len(observed),"models":dict(models),"workers":sorted(observed.values()),"errors":errors,"scope":"operator-provided host inventory vs gateway telemetry; not cryptographic or legal attestation"}

def compare_completions(before,after,workers,submitted):
    if before["day"]!=after["day"]:raise ValueError("ledger day changed; repeat on isolated test day")
    if type(submitted) is not int or submitted<0 or not workers or len(set(workers))!=len(workers):raise ValueError("invalid worker list or submitted count")
    b,a=before["completed"],after["completed"]
    if any(type(c) is not int or c<0 for c in list(b.values())+list(a.values())):raise ValueError("invalid completion counter")
    deltas={k:a.get(k,0)-b.get(k,0) for k in workers}
    other=(set(a)|set(b))-set(workers)
    unexpected=not set(b)<=set(a) or any(a.get(k,0)!=b.get(k,0) for k in other)
    coverage=sum(v>0 for v in deltas.values())
    return {"all_workers_completed":coverage==len(workers),"workers_with_completion":coverage,"completion_delta":sum(deltas.values()),"delta_matches_jobs":sum(deltas.values())==submitted and not unexpected and all(v>=0 for v in deltas.values()),"per_worker":deltas}

class HTTP:
    def __init__(self,url,ca):
        p=urlsplit(url)
        if p.scheme!="https" and not(p.scheme=="http" and p.hostname=="127.0.0.1"):raise ValueError("HTTPS required outside loopback")
        if not p.hostname or p.username is not None or p.password is not None or p.path not in ("","/") or p.query or p.fragment:raise ValueError("invalid Hub origin")
        self.url=url.rstrip("/");self.opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect(),urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=ca)))
    def call(self,path,token,body=None,key=None):
        headers={"Authorization":"Bearer "+token}
        if body is not None:headers["Content-Type"]="application/json"
        if key:headers["Idempotency-Key"]=key
        req=urllib.request.Request(self.url+path,data=json.dumps(body).encode() if body is not None else None,headers=headers)
        with self.opener.open(req,timeout=12) as r:return json.load(r)
def accept(client,inventory,expected,admin,tenant=None,rounds=4,concurrency=32,timeout=120):
    pre=inventory_gate(client.call("/admin/summary",admin),inventory,expected)
    result={"inventory":pre,"execution":"not_requested"}
    if not pre["eligible"] or tenant is None:return result
    if not 1<=rounds<=8 or not 1<=concurrency<=64 or not 10<=timeout<=600:raise ValueError("bounded test arguments required")
    before=client.call("/admin/worker-completions",admin)
    # Deterministic small matmul; not a performance benchmark for accelerator hardware.
    n=16;identity=[[int(i==j) for j in range(n)] for i in range(n)];ones=[[1]*n for _ in range(n)]
    payload={"profile":"matmul","payload":{"op":"matmul","a":identity,"b":ones}}
    run=str(uuid.uuid4());count=expected*rounds;start=time.monotonic();deadline=start+timeout
    stop=threading.Event()
    def job(i):
        t=time.monotonic()
        if stop.is_set() or t>=deadline:return "not_sent",0.0
        try:
            jid=client.call("/v1/jobs",tenant,payload,run+"-"+str(i))["id"]
            while time.monotonic()<deadline:
                actual=client.call("/v1/jobs/"+jid,tenant)
                if actual["status"]=="succeeded":return ("passed" if actual["result"]==ones else "bad_result"),time.monotonic()-t
                if actual["status"] not in ("queued","running"):return "terminal_failure",time.monotonic()-t
                time.sleep(.15)
            stop.set();return "unresolved",time.monotonic()-t
        except Exception:
            stop.set();return "unresolved",time.monotonic()-t
    with concurrent.futures.ThreadPoolExecutor(concurrency) as ex:done=list(ex.map(job,range(count)))
    outcomes=collections.Counter(v for v,_ in done);accepted=outcomes["passed"];latencies=sorted(t for v,t in done if v!="not_sent")
    delta=compare_completions(before,client.call("/admin/worker-completions",admin),pre["workers"],accepted)
    result.update(execution="completed" if not stop.is_set() else "stopped_new_submissions",run_id=run,planned=count,attempted=count-outcomes["not_sent"],outcomes=dict(outcomes),successful_reference_results=accepted,elapsed_s=round(time.monotonic()-start,3),client_latency_p95_s=round(latencies[max(0,(95*len(latencies)+99)//100-1)],3) if latencies else None,coverage=delta,pass_reference_and_coverage=accepted==count and delta["all_workers_completed"] and delta["delta_matches_jobs"])
    return result
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--hub",required=True);p.add_argument("--inventory",required=True);p.add_argument("--expected",type=int,required=True);p.add_argument("--admin-env",default="GF_ACCEPT_ADMIN");p.add_argument("--tenant-env",default="GF_ACCEPT_TENANT");p.add_argument("--ca");p.add_argument("--execute",action="store_true");p.add_argument("--confirm-isolated-test-cluster",action="store_true");p.add_argument("--rounds",type=int,default=4);p.add_argument("--concurrency",type=int,default=32);p.add_argument("--timeout",type=int,default=120);a=p.parse_args()
    if a.execute and not a.confirm_isolated_test_cluster:p.error("job submission requires explicit isolated test-cluster attestation")
    admin=os.environ.get(a.admin_env);tenant=os.environ.get(a.tenant_env) if a.execute else None
    if not admin or (a.execute and (not tenant or tenant==admin)):p.error("separate named credentials required")
    r=accept(HTTP(a.hub,a.ca),json.loads(Path(a.inventory).read_text()),a.expected,admin,tenant,a.rounds,a.concurrency,a.timeout)
    print(json.dumps(r,indent=2))
    if not r["inventory"]["eligible"] or (a.execute and not r.get("pass_reference_and_coverage")):sys.exit(2)

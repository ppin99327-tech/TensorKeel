"""One-card operator-controlled test. No cluster mutation or automatic GPU fault injection."""
import argparse, json, math, os, re, time, uuid
from pathlib import Path
from urllib.error import HTTPError
from broker import CPUBackend, TorchBackend
from telemetry import discover
from gpu_acceptance import HTTP, inventory_gate, compare_completions

P={"op":"matmul","a":[[1,2,-3],[4,-5,6]],"b":[[7,-8],[9,10],[-11,12]]}
EXPECTED=CPUBackend().batch([P])[0]

def exact_result(actual):
    if not isinstance(actual,list) or len(actual)!=len(EXPECTED):return False
    return all(isinstance(row,list) and len(row)==len(exp) and all(type(a) in (int,float) and math.isfinite(a) and abs(a-b)<=1e-5 for a,b in zip(row,exp)) for row,exp in zip(actual,EXPECTED))

def pod_probe(image_id):
    """Run only inside the authorized exclusive one-card test Pod."""
    if not re.fullmatch(r".+@sha256:[0-9a-f]{64}",image_id):raise ValueError("provide immutable worker image digest")
    physical=discover()
    b=TorchBackend()
    t=b.torch
    # Actual implementation is forced CUDA; the direct CUDA operation separately
    # verifies the tensor device, synchronizes and compares against CPU reference.
    out=b.batch([P])[0]
    with t.inference_mode():
        a=t.tensor(P["a"],dtype=t.float32,device="cuda:0")
        c=t.matmul(a,t.tensor(P["b"],dtype=t.float32,device="cuda:0"))
        if not c.is_cuda or c.device.index!=0:raise RuntimeError("unexpected non-CUDA tensor")
        t.cuda.synchronize(0)
        if not exact_result(c.cpu().tolist()) or not exact_result(out):raise RuntimeError("GPU result differs from CPU reference")
    return {"scope":"operator-run probe on exclusive visible whole GPU; image digest supplied by operator","physical":physical,"torch_version":str(t.__version__),"cuda_runtime":t.version.cuda,"device_name":t.cuda.get_device_name(0),"compute_capability":list(t.cuda.get_device_capability(0)),"expected":EXPECTED,"result":out,"cuda_verified":True,"runtime_image":image_id}

def reject(client,path,token,code,body=None,key=None,reason=None):
    try:client.call(path,token,body,key)
    except HTTPError as e:
        with e: raw=e.read(4096)
        if e.code!=code:raise RuntimeError(f"expected HTTP {code}, got {e.code}")
        if reason and reason not in json.loads(raw).get("error",""):raise RuntimeError("unexpected rejection reason")
        return
    raise RuntimeError("request unexpectedly allowed")

def wait_job(client,token,jid,deadline):
    while time.monotonic()<deadline:
        r=client.call("/v1/jobs/"+jid,token)
        if r["status"]=="succeeded":
            if not exact_result(r["result"]):raise RuntimeError("wrong reference result")
            return r
        if r["status"] not in {"queued","running"}:raise RuntimeError("terminal reference job failed")
        time.sleep(.2)
    raise TimeoutError("unresolved reference job; stop and inspect idempotency before retry")

def tenant_pilot(client,inventory,admin,a,b,timeout=120):
    if len({admin,a,b})!=3 or not all((admin,a,b)):raise ValueError("three distinct credentials required")
    if not 10<=timeout<=300:raise ValueError("bounded timeout required")
    pre=inventory_gate(client.call("/admin/summary",admin),inventory,1)
    if not pre["eligible"]:raise RuntimeError("fresh sole CUDA Worker required: "+str(pre["errors"]))
    u1=client.call("/v1/usage",a);u2=client.call("/v1/usage",b)
    if u1["tenant"]==u2["tenant"] or u1["today"] or u2["today"] or u1["quota"]["daily_units"]!=1 or u2["quota"]["daily_units"]<2:
        raise ValueError("fresh isolated tenant ledgers required; tenant A daily_units=1, tenant B >=2")
    before=client.call("/admin/worker-completions",admin)
    key="single-gpu-"+str(uuid.uuid4());deadline=time.monotonic()+timeout
    payload={"profile":"matmul","payload":P}
    ja=client.call("/v1/jobs",a,payload,key)["id"];jb=client.call("/v1/jobs",b,payload,key)["id"]
    if ja==jb or client.call("/v1/jobs",a,payload,key)["id"]!=ja or client.call("/v1/jobs",b,payload,key)["id"]!=jb:raise RuntimeError("tenant idempotency failure")
    reject(client,"/v1/jobs/"+ja,b,404);reject(client,"/v1/jobs/"+jb,a,404)
    reject(client,"/v1/jobs",a,400,payload,key+"-a-quota","tenant quota exceeded")
    jb2=client.call("/v1/jobs",b,payload,key+"-b-extra")["id"]
    for token,j in ((a,ja),(b,jb),(b,jb2)):wait_job(client,token,j,deadline)
    delta=compare_completions(before,client.call("/admin/worker-completions",admin),pre["workers"],3)
    if not delta["all_workers_completed"] or not delta["delta_matches_jobs"]:raise RuntimeError("unexpected completion counts; ensure exclusive pilot")
    return {"scope":pre["scope"],"worker":pre["workers"][0],"jobs":{"tenant_a":ja,"tenant_b":[jb,jb2]},"idempotency_key":key,"cross_tenant_denied":True,"quota_denied_a_b_remained_eligible":True,"results":3,"coverage":delta,"physical_path_claim":"requires real independently observed Pod probe; no hardware tenant isolation"}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest="mode",required=True)
    probe=sub.add_parser("probe");probe.add_argument("--image",required=True);probe.add_argument("--confirm-exclusive-lab",action="store_true")
    pilot=sub.add_parser("tenant-pilot");pilot.add_argument("--hub",required=True);pilot.add_argument("--inventory",required=True);pilot.add_argument("--ca");pilot.add_argument("--confirm-exclusive-lab",action="store_true");pilot.add_argument("--timeout",type=int,default=120)
    args=p.parse_args()
    if not args.confirm_exclusive_lab:p.error("explicit isolated-lab authorization required")
    if args.mode=="probe":r=pod_probe(args.image)
    else:r=tenant_pilot(HTTP(args.hub,args.ca),json.loads(Path(args.inventory).read_text()),*[os.environ.get(k) for k in ("GF_ACCEPT_ADMIN","GF_ACCEPT_TENANT_A","GF_ACCEPT_TENANT_B")],args.timeout)
    print(json.dumps(r,indent=2))

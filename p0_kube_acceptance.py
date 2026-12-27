"""Isolated kube_api_lab extension: apply engine manifests to real disposable API.
All Nodes/images are synthetic; no controllers, scheduler, kubelet or GPU.
"""
import copy
import tempfile
import sys
import json
from pathlib import Path
from serving_lifecycle import plan_service,apply_service,render_service
ROOT=Path(__file__).resolve().parent

def run(k,call,kubectl,kcfg):
    ns="gf-p0-serving"
    k("create","namespace",ns)
    k("create","namespace","gf-p0-router")
    for name in ("gf-p0-node-a","gf-p0-node-b"):
        node={"apiVersion":"v1","kind":"Node","metadata":{"name":name,"labels":{
            "kubernetes.io/hostname":name,"gpu-fabric.io/serving-pool":"gf-p0-pool",
            "nvidia.com/gpu.sharing-strategy":"none","nvidia.com/mig.strategy":"none"}},
            "spec":{}}
        call([kubectl,"--kubeconfig",kcfg,"create","-f","-"],payload=node)
        patch={"status":{"capacity":{"nvidia.com/gpu":"2","cpu":"8","memory":"32Gi","pods":"64"},
                         "allocatable":{"nvidia.com/gpu":"2","cpu":"8","memory":"32Gi","pods":"64"},
                         "conditions":[{"type":"Ready","status":"True"}]}}
        k("patch","node",name,"--subresource=status","--type=merge","-p",json.dumps(patch))
    base=json.loads((ROOT/"deploy/serving-templates.example.json").read_text())["reviewed-vllm"]
    results={}
    def runner(cmd,payload):
        r=call([kubectl,"--kubeconfig",kcfg,*cmd[1:]],payload=payload)
        return {"ok":True} if "apply" in cmd else json.loads(r.stdout) if r.stdout.strip() else {}
    for i,engine in enumerate(("vllm","sglang","llama_cpp")):
        s=copy.deepcopy(base);s.update(name="gf-p0-"+str(i),namespace=ns,context="isolated",engine=engine,replicas=1,min_available=1,runtime_contract="gf-serving-image-v1")
        s["artifact"]["format"]="gguf" if engine=="llama_cpp" else "safetensors"
        s["pool"]["name"]="gf-p0-pool";s["router"]["namespace"]="gf-p0-router"
        s["slots"]=s["slots"][:2]
        for j,slot in enumerate(s["slots"]):
            slot.update(node="gf-p0-node-"+("a" if j==0 else "b"),cluster_ip=f"10.96.0.{30+i*2+j}")
        p=plan_service(s);kw=dict(context="isolated",namespace=ns,confirm_plan_sha256=p["plan_sha256"],confirm_pool_review_sha256=s["pool"]["review_sha256"],runner=runner)
        dry=apply_service(p,**kw)
        assert dry["resources"]==5 and not dry["cluster_changed"]
        if i==0:
            live=apply_service(p,execute=True,wave_replica=s["slots"][0]["replica"],**kw)
            assert live["cluster_changed"] and live["resources"]==3 and not live["acceptance_confirmed"]
            assert apply_service(p,wave_replica=s["slots"][0]["replica"],**kw)["resources"]==3
            deployed=json.loads(k("-n",ns,"get","deployments","-o","json").stdout)["items"]
            pods=json.loads(k("-n",ns,"get","pods","-o","json").stdout)["items"]
            assert len(deployed)==1 and not pods
        results[engine]={"dry_run_resources":dry["resources"],"actual_disposable_api_wave":i==0}
    # The node label is deliberately changed between planning and applying.
    k("label","node","gf-p0-node-a","nvidia.com/mig.strategy=mixed","--overwrite")
    try:apply_service(p,**kw)
    except ValueError as exc:assert "exclusive" in str(exc)
    else:raise AssertionError("unapproved GPU mode admitted")
    assert len(json.loads(k("-n",ns,"get","deployment","-o","json").stdout)["items"])==1
    return {"scope":"real Kubernetes API state and server dry-run; synthetic Nodes/image refs; no Pods executed","engines":results,"unapproved_mig_mode_rejected":True,"runtime_gpu_verified":False}

def group_run(k,call,kubectl,kcfg):
    # Test fixtures, not independently observed inventory. The production
    # reservation guard requires operator provenance; only this disposable
    # API schema lab represents fictitious inventory as a test reviewer.
    sys.path.insert(0,str(ROOT/"tests"))
    try:
        from test_distributed_runtime import fixture
        from distributed_runtime import plan,reserve,render
    finally:sys.path.pop(0)
    k("create","namespace","gpu-lab")
    checks=[]
    with tempfile.TemporaryDirectory() as d:
        for n,per,transport in ((1,1,"tcp"),(1,8,"tcp"),(2,1,"infiniband"),(16,8,"infiniband")):
            spec=fixture(n,per,transport=transport,name=f"group-{n}-{per}")
            p=plan(spec);db=str(Path(d)/f"group-{n}-{per}.db")
            reserve(db,p,spec);objects=render(db,p)
            r=call([kubectl,"--kubeconfig",kcfg,"-n","gpu-lab","apply","--dry-run=server","--validate=strict","-f","-"],payload=objects)
            checks.append({"synthetic_gpus":n*per,"nodes":n,"transport":transport,"actual_api_dryrun":len([x for x in r.stdout.splitlines() if "dry run" in x])})
        assert not json.loads(k("-n","gpu-lab","get","jobs","-o","json").stdout)["items"]
    return {"scope":"real local API schema validation only; synthetic reviewed fixtures; no Job persisted, no NCCL/RDMA execution","checks":checks}

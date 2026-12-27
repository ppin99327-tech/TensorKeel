"""Read-only qualification by default; explicit bounded isolated live model-slice jobs.

No physical fault injection, driver modification, model downloads or hard-isolation claims.
"""
import argparse
import concurrent.futures as cf
import hashlib
import json
import math
import os
import ssl
import subprocess
import time
import urllib.error
import urllib.request
import uuid

from benchmark_live import NoRedirect, origin, result_metrics, aggregate_timing, slo_summary
from hub import gpu_id
from software_slices import parse_layout, ID
from telemetry import FIELDS, parse

MAX_INVENTORY_AGE = 900
MAX_RESPONSE = 8 * 1024 * 1024
TERMINAL = {"succeeded", "failed", "lost", "cancelled", "expired"}


def need(condition, message):
    if not condition:
        raise ValueError(message)


def canonical(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def name(value):
    need(isinstance(value, str) and ID.fullmatch(value), "invalid operator-configured identifier")
    return value


def collect(node):
    """Query only the local driver, never change GPU state."""
    try:
        p = subprocess.run(["nvidia-smi", "--query-gpu="+FIELDS, "--format=csv,noheader,nounits"],
                           text=True, capture_output=True, timeout=10, check=True)
        rows = [parse(line) for line in p.stdout.splitlines() if line.strip()]
        need(1 <= len(rows) <= 128 and len({gpu_id(r["uuid"]) for r in rows})==len(rows),
             "invalid physical inventory")
        return {"source": "local_nvidia_smi", "nodes": [{"node": name(node), "observed_at": time.time(), "gpus": rows}]}
    except (OSError, subprocess.SubprocessError, ValueError, RuntimeError):
        return {"source": "no_qualified_local_gpu_observation", "nodes": []}


def qualify(plan, inventory, summary, now=None):
    """Compare fresh independently supplied observations with Hub's reported topology.

    These inputs are not signed hardware attestations. A reviewer must establish
    provenance on each approved machine independently of the Hub and fixture code.
    """
    now = time.time() if now is None else now
    need(type(plan) is dict and isinstance(plan.get("parents"), list) and 1 <= len(plan["parents"]) <= 128,
         "plan requires 1..128 parent GPUs")
    need(inventory.get("source") in ("local_nvidia_smi", "operator_independent_nvidia_smi", "synthetic_fixture"),
         "independent inventory source required")
    fixture = inventory["source"] == "synthetic_fixture"
    observed = {}
    nodes = set()
    for n in inventory["nodes"]:
        nid = name(n["node"])
        need(nid not in nodes, "duplicate observation node")
        nodes.add(nid)
        ts = n["observed_at"]
        need(type(ts) in (int, float) and math.isfinite(ts) and 0 <= now-ts <= MAX_INVENTORY_AGE,
             "stale or future observation")
        for g in n["gpus"]:
            uid = gpu_id(g["uuid"])
            need(uid not in observed, "duplicate observed physical GPU")
            need(type(g["total_mib"]) is int and g["total_mib"]>0 and isinstance(g["model"], str)
                 and isinstance(g["driver"], str) and g["mig"].lower() in ("disabled","n/a","[n/a]","not supported","[not supported]"),
                 "invalid independent observation")
            if not fixture:
                need(not any(word in (g["model"]+" "+g["driver"]).lower() for word in ("simulat","fixture","synthetic")),
                     "fixture cannot pass as independent hardware")
            observed[uid] = (nid,g)
    workers = {w["id"]: w for w in summary["workers"]}
    need(len(workers)==len(summary["workers"]), "duplicate Hub Worker")
    tenants = {t["tenant"]:t["quota"] for t in summary["tenants"]}
    need(len(tenants)==len(summary["tenants"]), "duplicate Hub tenant")
    all_owners = {}
    for w in workers.values():
        if w.get("software_slice_layout"):
            layout = parse_layout(w["software_slice_layout"], w["backend"])
            for s in layout.slices:
                all_owners.setdefault(s.tenant,[]).append(w["id"])
    chosen = []
    seen_workers, seen_gpus, seen_owners = set(),set(),set()
    for p in plan["parents"]:
        wid, uid, profile = name(p["worker"]), gpu_id(p["gpu_uuid"]), name(p["profile"])
        need(wid not in seen_workers and uid not in seen_gpus, "duplicate planned Worker/GPU")
        seen_workers.add(wid); seen_gpus.add(uid)
        need(uid in observed and wid in workers, "planned inventory or Worker missing")
        w = workers[wid]
        node,g = observed[uid]
        need(sum(str(x.get("physical_id","")).lower()==uid.lower() for x in workers.values())==1,
             "GPU parent must be unique")
        need(w.get("backend")=="vllm" and w.get("profile")==profile and w.get("node")==node
             and gpu_id(w["physical_id"])==uid and w.get("state") in ("ready","busy")
             and w.get("hardware_slice") is False and not w.get("block_reason"),
             "parent Worker not healthy dedicated vLLM application slice owner")
        layout = parse_layout(w["software_slice_layout"],"vllm")
        need(layout.digest==p["layout_sha256"]==w["software_slice_layout_sha256"],
             "layout digest mismatch")
        need(p["slice_count"] in (2,4) and len(layout.slices)==p["slice_count"],
             "expected 2 or 4 model slices per parent")
        t = w["telemetry"]; age = w.get("telemetry_age_s")
        need(type(age) in (int,float) and math.isfinite(age) and 0<=age<=60
             and gpu_id(t["uuid"])==uid and t["model"]==g["model"] and t["driver"]==g["driver"]
             and t["total_mib"]==g["total_mib"]==layout.device_total_mib
             and t["mig"].lower()==g["mig"].lower(), "stale or inconsistent GPU telemetry")
        life=t["software_slice_status"]
        need(set(life)=={s.id for s in layout.slices}, "lifecycle IDs do not match")
        declared = p["tenant_token_envs"]
        need(set(declared)=={s.tenant for s in layout.slices}, "tenant token env mapping mismatch")
        parts=[]
        for s in layout.slices:
            q=tenants.get(s.tenant,{})
            need(s.tenant not in seen_owners and all_owners[s.tenant]==[wid]
                 and q.get("software_slice_only") is True and q.get("profiles")==[s.profile or profile]
                 and q.get("trust_domain")==w.get("trust_domain"), "ambiguous tenant placement")
            seen_owners.add(s.tenant)
            v=life[s.id]
            need(v.get("state") in ("cold","starting","ready","busy") and type(v.get("generation")) is int
                 and v["generation"]>=0 and v.get("last_error") is None, "slice lifecycle unhealthy")
            env=declared[s.tenant]
            need(isinstance(env,str) and env.startswith("GF_ACCEPT_") and env.isidentifier(), "token env must use GF_ACCEPT_ prefix")
            parts.append({"slice":s.id,"tenant":s.tenant,"token_env":env,"generation":v["generation"],
                          "state":v["state"],"profile":s.profile or profile,"max_context":layout.model_contract(s.profile).max_context if layout.heterogeneous else layout.max_context})
        chosen.append({"worker":wid,"profile":profile,"uuid":uid,"node":node,"model":g["model"],
                       "layout_sha256":layout.digest,"parts":parts})
    envs=[p["token_env"] for w in chosen for p in w["parts"]]
    need(len(set(envs))==len(envs),"unique tenant credentials required")
    return {"scope":"SYNTHETIC_FIXTURE" if fixture else "INDEPENDENT_INVENTORY_MATCH_NOT_ATTESTATION",
            "plan_sha256":canonical(plan),"inventory_sha256":canonical(inventory),
            "parents":chosen,"physical_gpu_attested":False,"hardware_isolation":False}


class HTTPS:
    def __init__(self, endpoint, ca_file=None):
        self.base=origin(endpoint,False)
        self.context=ssl.create_default_context(cafile=ca_file)

    def __call__(self, token, path, deadline, data=None, key=None, expected=200):
        remaining=deadline-time.monotonic()
        if remaining<=0:raise TimeoutError("benchmark deadline")
        headers={"Authorization":"Bearer "+token,"Accept":"application/json"}
        if data is not None:headers["Content-Type"]="application/json"
        if key:headers["Idempotency-Key"]=key
        req=urllib.request.Request(self.base+path, data=json.dumps(data).encode() if data is not None else None, headers=headers)
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect(),urllib.request.HTTPSHandler(context=self.context))
        try:
            with opener.open(req,timeout=min(10,remaining)) as response:
                status=response.status;raw=response.read(MAX_RESPONSE+1)
        except urllib.error.HTTPError as exc:
            status=exc.code;exc.close();raw=b"{}"
        need(status==expected and len(raw)<=MAX_RESPONSE,"unexpected response status or size")
        return json.loads(raw)


def execute(plan, inventory, transport, admin_token, token_lookup, *, confirmed=False, deadline_s=300,
            slo_e2e_s=60, concurrency=8):
    need(confirmed is True,"explicit isolated live acceptance approval required")
    need(inventory.get("source")!="synthetic_fixture","synthetic inventory may not authorize live testing")
    need(1<=concurrency<=16 and 1<=deadline_s<=900 and 0<slo_e2e_s<=deadline_s,"invalid workload limits")
    deadline=time.monotonic()+deadline_s
    before=qualify(plan,inventory,transport(admin_token,"/admin/summary",deadline))
    counts_before=transport(admin_token,"/admin/worker-completions",deadline)
    work=[(w,p) for w in before["parents"] for p in w["parts"]]
    tokens=[token_lookup(p["token_env"]) for _,p in work]
    need(all(isinstance(t,str) and len(t)>=16 and t!=admin_token for t in tokens) and len(set(tokens))==len(tokens),
         "distinct authorized tenant tokens required")
    # Explicitly verify each dedicated tenant identity before any submissions.
    for (w,p),token in zip(work,tokens):
        usage=transport(token,"/v1/usage",deadline)
        need(usage["tenant"]==p["tenant"] and usage["quota"]["software_slice_only"] is True and usage["quota"]["profiles"]==[p["profile"]],
             "credential does not match declared tenant")
        need(not any(x["status"] in ("queued","running") for x in usage["today"]),"test tenant has active jobs")
    run=uuid.uuid4().hex
    started=time.monotonic()
    def job(i):
        w,p=work[i];token=tokens[i];start=time.monotonic()
        key=f"gf-accept-{run}-{i}"
        payload={"profile":p["profile"],"payload":{"op":"generate","prompt":"Write the word hello.","max_tokens":8,"stream":False}}
        jid=None
        try:
            r=transport(token,"/v1/jobs",deadline,payload,key,202);jid=r["id"]
            need(str(uuid.UUID(jid))==jid,"malformed job receipt")
            need(transport(token,"/v1/jobs",deadline,payload,key,202)["id"]==jid,"idempotency mismatch")
            # Another slice on precisely the same parent must not read the result.
            other=next(j for j,(ow,op) in enumerate(work) if ow["worker"]==w["worker"] and j!=i)
            transport(tokens[other],"/v1/jobs/"+jid,deadline,expected=404)
            while time.monotonic()<deadline:
                v=transport(token,"/v1/jobs/"+jid,deadline)
                need(v["id"]==jid and v["profile"]==p["profile"],"job receipt mismatch")
                status=v["status"]
                if status in TERMINAL:
                    if status!="succeeded":return {"status":status,"worker":w["worker"],"slice":p["slice"],"job":jid}
                    tok,ttft=result_metrics(v["result"],8)
                    if tok is not None and tok<=0:tok=None
                    return {"status":"succeeded","e2e":time.monotonic()-start,"tokens":tok,"engine_ttft":ttft,
                            "worker":w["worker"],"slice":p["slice"],"job":jid,"cross_tenant_denial":True}
                need(status in ("queued","running"),"unexpected job status")
                time.sleep(.25)
        except (ValueError,TimeoutError,OSError,KeyError,TypeError):
            pass
        return {"status":"unconfirmed","worker":w["worker"],"slice":p["slice"],"job":jid}
    with cf.ThreadPoolExecutor(max_workers=concurrency) as ex:
        results=list(ex.map(job,range(len(work))))
    elapsed=max(.000001,time.monotonic()-started)
    pass_count=sum(r["status"]=="succeeded" for r in results)
    lifecycle_verified=False; completion_delta={}
    try:
        # Heartbeat may lag completion: bounded read-only post-check.
        while time.monotonic()<deadline:
            after=qualify(plan,inventory,transport(admin_token,"/admin/summary",deadline))
            current={p["slice"]+":"+p["tenant"]:p for w in after["parents"] for p in w["parts"]}
            lifecycle_verified=all(current[p["slice"]+":"+p["tenant"]]["generation"]>=max(1,p["generation"]+(p["state"]=="cold")) for _,p in work)
            if lifecycle_verified:break
            time.sleep(.5)
        end=transport(admin_token,"/admin/worker-completions",deadline)
        if end["day"]==counts_before["day"]:
            completion_delta={w["worker"]:end["completed"].get(w["worker"],0)-counts_before["completed"].get(w["worker"],0) for w in before["parents"]}
    except (TimeoutError,ValueError,OSError,KeyError,TypeError):
        pass
    successes=[r for r in results if r["status"]=="succeeded"]
    tok=[r["tokens"] for r in successes if r["tokens"] is not None]
    exact_counts=all(completion_delta.get(w["worker"])==len(w["parts"]) for w in before["parents"])
    goodput=slo_summary(results,elapsed,slo_e2e_s)
    return {"scope":"APPROVED_ISOLATED_ENDPOINT_INVENTORY_CORRELATED_NOT_GPU_ATTESTATION",
            "plan_sha256":before["plan_sha256"],"inventory_sha256":before["inventory_sha256"],
            "parents":len(before["parents"]),"requested_slices":len(work),"successful_receipts":pass_count,
            "same_parent_cross_tenant_denials":sum(r.get("cross_tenant_denial",False) for r in results),
            "lifecycle_verified":lifecycle_verified,"worker_completion_deltas":completion_delta,
            "exact_isolated_worker_counts":exact_counts,"physical_gpu_attested":False,"hardware_isolation":False,
            "client_e2e":aggregate_timing([r["e2e"] for r in successes]),
            "completion_token_samples":len(tok),"completion_tokens_per_s":round(sum(tok)/elapsed,6) if len(tok)==len(work) else None,
            "engine_ttft":"unavailable for non-streaming slice path",
            "goodput":goodput,
            "acceptance_passed":pass_count==len(work) and len(tok)==len(work) and lifecycle_verified and exact_counts and goodput["confirmed_good_requests"]==len(work),
            "receipts":results,"elapsed_s":round(elapsed,6),
            "notes":"No per-job signed hardware receipt; placement inferred from exclusive configuration and isolated Worker completion counters. Timeout may leave jobs active; inspect listed job IDs. No physical fault or GPU-memory isolation tested."}


def load(path):
    with open(path,encoding="utf-8") as f:return json.load(f)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="command")
    c=sub.add_parser("collect");c.add_argument("--node",required=True)
    r=sub.add_parser("review")
    for x in (r,):
        x.add_argument("--plan",required=True);x.add_argument("--inventory",required=True);x.add_argument("--summary",required=True)
    live=sub.add_parser("live")
    live.add_argument("--plan",required=True);live.add_argument("--inventory",required=True)
    live.add_argument("--endpoint",required=True);live.add_argument("--ca-file")
    live.add_argument("--admin-token-env",default="GF_ACCEPT_ADMIN")
    live.add_argument("--confirm-isolated-live",action="store_true")
    live.add_argument("--deadline-s",type=float,default=300);live.add_argument("--slo-e2e-s",type=float,default=60)
    live.add_argument("--concurrency",type=int,default=8)
    a=p.parse_args(argv)
    try:
        if a.command in (None,"collect"):
            result=collect(a.node if a.command else "local");passed=bool(result["nodes"])
        elif a.command=="review":
            result=qualify(load(a.plan),load(a.inventory),load(a.summary));passed=True
        else:
            need(a.confirm_isolated_live,"explicit isolated live acceptance approval required")
            admin=os.environ.get(a.admin_token_env)
            need(isinstance(admin,str) and len(admin)>=16,"approved admin/viewer token required")
            result=execute(load(a.plan),load(a.inventory),HTTPS(a.endpoint,a.ca_file),admin,os.environ.get,
                           confirmed=True,deadline_s=a.deadline_s,slo_e2e_s=a.slo_e2e_s,concurrency=a.concurrency)
            passed=result["acceptance_passed"]
        print(json.dumps(result,indent=2));return 0 if passed else 2
    except (ValueError,KeyError,TypeError,OSError,RuntimeError) as exc:
        p.error(str(exc))


if __name__=="__main__":raise SystemExit(main())

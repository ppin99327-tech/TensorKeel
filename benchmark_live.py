"""Bounded vLLM workload acceptance client for an operator-approved isolated endpoint.

Reports client-observed timings and returned usage; does not attest to physical
hardware, GPU memory isolation, model correctness, or a production SLO.
No endpoint is contacted without an explicit invocation/approval.
"""
import argparse
import collections
import concurrent.futures as cf
import hashlib
import json
import math
import os
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

MAX_RESPONSE=1024*1024
TERMINAL={"succeeded","failed","lost","cancelled","expired"}
SAFE_ID=re.compile(r"[A-Za-z0-9_-]{1,128}")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def workload(count):
    # Identical generated prompts for each policy. No user files/customer data.
    prompts=[]
    for i in range(count):
        repeats=(1,4,12,24)[i%4]
        text="Summarize the following synthetic scheduling scenario in one sentence. "+("A queue holds independent test jobs with bounded resources. "*repeats)+f"Case {i%12}."
        prompts.append({"op":"generate","prompt":text,"max_tokens":(32,64,96,128)[i%4],"stream":True})
    return prompts


def percentile(values,q):
    if not values:return None
    a=sorted(values);return round(a[max(0,math.ceil(q*len(a))-1)],6)


def aggregate_timing(values):
    return {"samples":len(values),"p50_s":percentile(values,.5),"p95_s":percentile(values,.95)}


def finite(v):
    return type(v) in (int,float) and math.isfinite(v) and v>=0


def origin(endpoint,fixture):
    u=urllib.parse.urlsplit(endpoint)
    if (u.scheme!="https" and not (fixture and u.scheme=="http" and u.hostname=="127.0.0.1")
        or not u.hostname or u.username or u.password or u.query or u.fragment or u.path not in ("","/")):
        raise ValueError("HTTPS origin required (literal localhost HTTP only for explicitly selected fixtures)")
    return endpoint.rstrip("/")


def result_metrics(r,limit):
    if not isinstance(r,dict) or not isinstance(r.get("text"),str) or len(r["text"].encode())>MAX_RESPONSE:
        raise ValueError("malformed completion")
    usage=r.get("usage",{});timing=r.get("timing",{})
    tokens=None
    if isinstance(usage,dict):
        t=usage.get("completion_tokens")
        if type(t) is int and 0<=t<=limit:tokens=t
    ttft=None
    if isinstance(timing,dict):
        t=timing.get("ttft_s");wall=timing.get("wall_s")
        if finite(t) and finite(wall) and t<=wall:ttft=float(t)
    return tokens,ttft


def slo_summary(results,elapsed,e2e_limit=None,engine_ttft_limit=None):
    """Measured successful-request goodput; no missing sample is a pass."""
    if e2e_limit is None and engine_ttft_limit is None:return None
    good=known_miss=unknown=failed=0
    for r in results:
        if r["status"]!="succeeded":
            failed+=1;continue
        checks=[]
        if e2e_limit is not None:checks.append((r.get("e2e"),e2e_limit))
        if engine_ttft_limit is not None:checks.append((r.get("engine_ttft"),engine_ttft_limit))
        if any(finite(value) and value>limit for value,limit in checks):known_miss+=1
        elif any(not finite(value) for value,_ in checks):unknown+=1
        else:good+=1
    n=len(results)
    return {"limits":{"client_e2e_s":e2e_limit,"reported_engine_ttft_s":engine_ttft_limit},
            "offered_requests":n,"confirmed_good_requests":good,"known_latency_misses":known_miss,
            "successful_but_missing_required_metric":unknown,"unsuccessful_or_not_started":failed,
            "confirmed_attainment_fraction":round(good/n,6),
            "attainment_upper_bound":round((good+unknown)/n,6),
            "confirmed_request_goodput_per_s":round(good/elapsed,6),
            "exact_request_goodput_per_s":round(good/elapsed,6) if not unknown else None}

def run(endpoint,token,profile,*,jobs=48,concurrency=4,deadline_s=90,max_run_s=900,poll_s=.25,ca_file=None,fixture=False,slo_e2e_s=None,slo_engine_ttft_s=None):
    url=origin(endpoint,fixture)
    if not token or not SAFE_ID.fullmatch(profile) or not 1<=jobs<=500 or not 1<=concurrency<=min(jobs,32) or not 1<=deadline_s<=300 or not 1<=max_run_s<=1800 or not .05<=poll_s<=2:
        raise ValueError("invalid bounded benchmark configuration")
    for limit in (slo_e2e_s,slo_engine_ttft_s):
        if limit is not None and (not finite(limit) or not 0<limit<=deadline_s):raise ValueError("SLO threshold must be positive and no greater than the per-request deadline")
    ctx=ssl.create_default_context(cafile=ca_file)
    items=workload(jobs)
    digest=hashlib.sha256(json.dumps(items,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    run_id=uuid.uuid4().hex
    global_deadline=time.monotonic()+max_run_s
    def request(path,deadline,method="GET",data=None,key=None):
        rest=deadline-time.monotonic()
        if rest<=0:raise TimeoutError("deadline")
        headers={"Authorization":"Bearer "+token,"Accept":"application/json"}
        if data is not None:headers["Content-Type"]="application/json"
        if key:headers["Idempotency-Key"]=key
        req=urllib.request.Request(url+path,method=method,data=json.dumps(data).encode() if data is not None else None,headers=headers)
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect(),urllib.request.HTTPSHandler(context=ctx))
        with opener.open(req,timeout=min(10,rest)) as response:
            data=response.read(MAX_RESPONSE+1)
            if len(data)>MAX_RESPONSE:raise ValueError("response exceeds cap")
            body=json.loads(data)
            if not isinstance(body,dict):raise ValueError("invalid envelope")
            return body
    def one(i):
        start=time.monotonic();deadline=min(start+deadline_s,global_deadline);item=items[i];jid=None
        if deadline<=start:return {"status":"not_started_global_deadline"}
        try:
            res=request("/v1/jobs",deadline,"POST",{"profile":profile,"payload":item},f"gfbench-{run_id}-{i}")
            jid=res.get("id")
            if not isinstance(jid,str) or not SAFE_ID.fullmatch(jid):raise ValueError("job id")
            while time.monotonic()<deadline:
                state=request("/v1/jobs/"+jid,deadline)
                if state.get("id")!=jid:raise ValueError("receipt mismatch")
                status=state.get("status")
                if status in TERMINAL:
                    if status!="succeeded":return {"status":status}
                    tok,ttft=result_metrics(state.get("result"),item["max_tokens"])
                    q=None
                    if finite(state.get("created")) and finite(state.get("started")) and state["started"]>=state["created"]:
                        q=state["started"]-state["created"]
                    return {"status":"succeeded","e2e":time.monotonic()-start,"tokens":tok,"engine_ttft":ttft,"queue":q}
                if status not in ("queued","running"):raise ValueError("unexpected receipt status")
                time.sleep(min(poll_s,max(0,deadline-time.monotonic())))
            raise TimeoutError("deadline")
        except urllib.error.HTTPError as e:
            # Only expose status, never response body or credentials.
            code=e.code;e.close();return {"status":f"http_{code}"}
        except TimeoutError:
            return {"status":"deadline_unconfirmed"}
        except (OSError,ValueError,RuntimeError):
            return {"status":"transport_or_invalid_receipt"}
    start=time.monotonic()
    with cf.ThreadPoolExecutor(max_workers=concurrency) as pool:
        results=list(pool.map(one,range(jobs)))
    elapsed=time.monotonic()-start
    success=[r for r in results if r["status"]=="succeeded"]
    tokens=[r["tokens"] for r in success if r["tokens"] is not None]
    return {"scope":"LOCAL_HTTP_FIXTURE_NOT_GPU" if fixture else "CLIENT_OBSERVED_APPROVED_ENDPOINT_NOT_HARDWARE_ATTESTATION",
            "hardware_attested":False,"workload_sha256":digest,"profile":profile,"jobs":jobs,"concurrency":concurrency,
            "deadline_per_request_s":deadline_s,"global_deadline_s":max_run_s,"poll_interval_s":poll_s,
            "results":dict(collections.Counter(r["status"] for r in results)),"complete":len(success)==jobs,
            "elapsed_s":round(elapsed,6),"successful_requests_per_s":round(len(success)/elapsed,6),
            "client_e2e":aggregate_timing([r["e2e"] for r in success]),
            "reported_engine_ttft":aggregate_timing([r["engine_ttft"] for r in success if r["engine_ttft"] is not None]),
            "reported_queue_wait":aggregate_timing([r["queue"] for r in success if r["queue"] is not None]),
            "slo_goodput":slo_summary(results,elapsed,slo_e2e_s,slo_engine_ttft_s),
            "completion_token_samples":len(tokens),"reported_completion_tokens_per_s":round(sum(tokens)/elapsed,6) if len(tokens)==len(success)==jobs else None,
            "notes":["Client E2E includes polling resolution; engine TTFT and token counts come from the service, not an independent tokenizer.",
                     "Timeouts may leave jobs running. Use only a disposable benchmark tenant and inspect its jobs before cleanup.",
                     "No model output, credentials or endpoint stored. Model correctness and hardware allocation require separate validation."]}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--endpoint",required=True);p.add_argument("--profile",required=True)
    p.add_argument("--token-env",default="GPU_FABRIC_BENCH_TOKEN");p.add_argument("--ca-file")
    p.add_argument("--jobs",type=int,default=48);p.add_argument("--concurrency",type=int,default=4)
    p.add_argument("--deadline-s",type=float,default=90);p.add_argument("--max-run-s",type=float,default=900);p.add_argument("--poll-s",type=float,default=.25)
    p.add_argument("--slo-e2e-s",type=float);p.add_argument("--slo-engine-ttft-s",type=float)
    p.add_argument("--confirm-isolated-benchmark",action="store_true")
    p.add_argument("--fixture-local-http",action="store_true")
    a=p.parse_args()
    if not a.confirm_isolated_benchmark:p.error("explicit isolated benchmark approval required")
    result=run(a.endpoint,os.environ.get(a.token_env),a.profile,jobs=a.jobs,concurrency=a.concurrency,deadline_s=a.deadline_s,max_run_s=a.max_run_s,poll_s=a.poll_s,ca_file=a.ca_file,fixture=a.fixture_local_http,slo_e2e_s=a.slo_e2e_s,slo_engine_ttft_s=a.slo_engine_ttft_s)
    print(json.dumps(result,indent=2));return 0 if result["complete"] else 2

if __name__=="__main__":raise SystemExit(main())

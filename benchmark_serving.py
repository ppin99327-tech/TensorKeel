"""Bounded open-loop SSE benchmark for reviewed serving endpoints. No GPU attestation."""
import argparse
import collections
import concurrent.futures as cf
import hashlib
import http.client
import json
import math
import os
import re
import ssl
import sys
import time
import urllib.parse
import uuid
from benchmark_live import percentile,finite,origin

PROFILES={1:(12,2,4),2:(24,4,8),8:(96,16,32),128:(256,32,64)}
HEX=re.compile(r"[a-f0-9]{64}")
IDENT=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
MAX_STREAM=2*1024*1024
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()
def hashvalue(v):return hashlib.sha256(canonical(v)).hexdigest()
def need(ok,msg="invalid benchmark configuration"):
    if not ok:raise ValueError(msg)
def timing(xs):
    return {"samples":len(xs),**{f"p{q}_s":percentile(xs,q/100) for q in (50,95,99)}}
def workload(n):
    return [{"prompt":"Synthetic scheduling example: "+("independent queue work with bounded resources. "*(1,4,12,24)[i%4])+f" scenario {i%12}.","max_tokens":(32,64,96,128)[i%4],"temperature":0,"stream":True,"stream_options":{"include_usage":True}} for i in range(n)]

def validate(cfg,fixture=False):
    fields={"schema","scenario_gpu_count","model","model_artifact_sha256","tokenizer_sha256","runtime_label","runtime_review_sha256","hardware_review_sha256","environment_review_sha256","cache_state","endpoint","token_env","ca_file","requests","concurrency","offered_rps","per_request_deadline_s","global_deadline_s","slo","hourly_total_usd"}
    need(type(cfg) is dict and set(cfg)==fields and cfg["schema"]=="gf-serving-benchmark-v1")
    need(type(cfg["scenario_gpu_count"]) is int and cfg["scenario_gpu_count"] in PROFILES)
    for k in ("model","runtime_label"):need(type(cfg[k]) is str and IDENT.fullmatch(cfg[k]))
    for k in ("model_artifact_sha256","tokenizer_sha256","runtime_review_sha256","hardware_review_sha256","environment_review_sha256"):need(type(cfg[k]) is str and HEX.fullmatch(cfg[k]))
    need(cfg["cache_state"] in ("cold","warm","uncontrolled"))
    need(type(cfg["token_env"]) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{2,63}",cfg["token_env"]))
    origin(cfg["endpoint"],fixture);need(cfg["ca_file"] is None or type(cfg["ca_file"]) is str)
    req=cfg["requests"];cc=cfg["concurrency"];rate=cfg["offered_rps"];per=cfg["per_request_deadline_s"];glob=cfg["global_deadline_s"]
    need(type(req) is int and 1<=req<=512 and type(cc) is int and 1<=cc<=min(req,64))
    need(all(finite(x) for x in (rate,per,glob)) and .1<=rate<=256 and .1<=per<=120 and .1<=glob<=1800 and (req-1)/rate<glob)
    slo=cfg["slo"];need(type(slo) is dict and set(slo)=={"e2e_s","ttft_s","tpot_s","attainment_fraction"})
    need(all(finite(slo[k]) and 0<slo[k]<=per for k in ("e2e_s","ttft_s","tpot_s")) and finite(slo["attainment_fraction"]) and 0<slo["attainment_fraction"]<=1)
    cost=cfg["hourly_total_usd"];need(cost is None or finite(cost) and cost<=10**6)
    return cfg

def _stream(url,token,model,item,key,deadline):
    u=urllib.parse.urlsplit(url);context=None
    start=time.monotonic();rest=deadline-start
    if rest<=0:return {"status":"deadline_not_started"}
    # URL/credentials are never written into reports, nor forwarded through
    # redirects or ambient proxies. Only the approved fixed endpoint is used.
    conn=None
    try:
        ctx=item.pop("_ssl")
        conn=(http.client.HTTPSConnection(u.hostname,u.port or 443,timeout=rest,context=ctx) if u.scheme=="https" else http.client.HTTPConnection(u.hostname,u.port or 80,timeout=rest))
        body=canonical({"model":model,**item})
        conn.request("POST","/v1/completions",body,{"Authorization":"Bearer "+token,"Idempotency-Key":key,"Content-Type":"application/json","Accept":"text/event-stream"})
        rsp=conn.getresponse()
        if rsp.status!=200:return {"status":"deduplicated" if rsp.status==409 else f"http_{rsp.status}"}
        need("text/event-stream" in (rsp.getheader("Content-Type") or "").lower(),"not SSE")
        buf=b"";total=0;event=[];first=last=None;finish=False;done=False;usage=None;rid=None
        while not done:
            rem=deadline-time.monotonic()
            if rem<=0:raise TimeoutError()
            sock=conn.sock or (getattr(getattr(rsp.fp,"raw",None),"_sock",None) if rsp.fp else None)
            if sock is not None:sock.settimeout(rem)
            chunk=rsp.read1(16384)
            if not chunk:break
            now=time.monotonic()
            if now>deadline:raise TimeoutError()
            total+=len(chunk);need(total<=MAX_STREAM,"stream cap")
            buf+=chunk
            while b"\n" in buf:
                line,buf=buf.split(b"\n",1);line=line.rstrip(b"\r");need(len(line)<=131072,"SSE line bound")
                if line.startswith(b"data:"):
                    event.append(line[5:].lstrip());need(len(event)<=16,"event cap");continue
                if line or not event:continue
                raw=b"\n".join(event);event=[]
                if raw==b"[DONE]":
                    done=True;break
                obj=json.loads(raw);need(type(obj) is dict and not obj.get("error") and obj.get("model")==model)
                this=obj.get("id");need(type(this) is str and IDENT.fullmatch(this));need(rid is None or rid==this,"identity mismatch");rid=this
                choices=obj.get("choices");need(type(choices) is list and len(choices)<=1)
                if choices:
                    c=choices[0];need(type(c) is dict and c.get("index")==0 and type(c.get("text","")) is str)
                    if c.get("text"):
                        need(not finish and usage is None,"text after finish")
                        first=now if first is None else first;last=now
                    if c.get("finish_reason") is not None:
                        need(not finish and c["finish_reason"] in ("stop","length","content_filter"),"unexpected finish")
                        finish=True
                if obj.get("usage") is not None:
                    v=obj["usage"];need(finish and not choices and usage is None and type(v) is dict)
                    i=v.get("prompt_tokens");o=v.get("completion_tokens");t=v.get("total_tokens")
                    need(type(i) is int and 0<=i<=10**9 and type(o) is int and 0<=o<=item["max_tokens"] and type(t) is int and i+o==t)
                    usage=(i,o)
            need(len(buf)<=131072,"SSE line cap")
        need(done and finish and usage is not None and (usage[1]==0 or first is not None),"unconfirmed stream")
        end=time.monotonic()
        # TTFT is first nonempty SSE text; TPOT is interval from first to
        # last visible text divided by reported tokens minus one; batching or
        # coalescing makes TPOT unavailable, never inferred engine time.
        return {"status":"succeeded","e2e":end-start,"ttft":None if first is None else first-start,
                "tpot":None if usage[1]<=1 or last==first else (last-first)/(usage[1]-1),"input_tokens":usage[0],"output_tokens":usage[1],"receipt":rid}
    except TimeoutError:return {"status":"deadline_unconfirmed"}
    except (OSError,ValueError,TypeError,KeyError,RuntimeError,http.client.HTTPException):return {"status":"transport_or_invalid_stream"}
    finally:
        if conn:conn.close()

def run(cfg,token,*,fixture=False):
    validate(cfg,fixture);need(type(token) is str and 1<=len(token)<=4096 and "\r" not in token and "\n" not in token)
    ctx=ssl.create_default_context(cafile=cfg["ca_file"])
    items=workload(cfg["requests"]);n=len(items);rate=cfg["offered_rps"];start=time.monotonic();deadline=start+cfg["global_deadline_s"];runid=uuid.uuid4().hex
    results={};active={}
    def harvest():
        for f,i in list(active.items()):
            if f.done():
                results[i]=f.result();del active[f]
    with cf.ThreadPoolExecutor(max_workers=cfg["concurrency"]) as pool:
        for i,item in enumerate(items):
            offered=start+i/rate;delay=offered-time.monotonic()
            if delay>0:time.sleep(delay)
            harvest()
            if time.monotonic()>=deadline:results[i]={"status":"deadline_not_started"}
            elif len(active)>=cfg["concurrency"]:results[i]={"status":"local_offer_dropped"}
            else:
                per=min(deadline,offered+cfg["per_request_deadline_s"])
                active[pool.submit(_stream,cfg["endpoint"],token,cfg["model"],{**item,"_ssl":ctx},f"gfbench-{runid}-{i}",per)]=i
        for f in cf.as_completed(active):results[active[f]]=f.result()
    elapsed=max(time.monotonic()-start,1e-9)
    ordered=[results[i] for i in range(n)];seen=set();ok=[]
    for r in ordered:
        if r["status"]!="succeeded":continue
        if r["receipt"] in seen:r["status"]="duplicate_receipt";continue
        seen.add(r["receipt"]);ok.append(r)
    slo=cfg["slo"];good=sum(all(finite(r.get(k)) and r[k]<=slo[k+"_s"] for k in ("e2e","ttft","tpot")) for r in ok)
    ins=sum(r["input_tokens"] for r in ok);outs=sum(r["output_tokens"] for r in ok)
    cost=cfg["hourly_total_usd"];run_cost=cost*elapsed/3600 if cost is not None else None
    comparison={k:cfg[k] for k in ("scenario_gpu_count","model","model_artifact_sha256","tokenizer_sha256","hardware_review_sha256","environment_review_sha256","cache_state","requests","concurrency","offered_rps","per_request_deadline_s","global_deadline_s","slo")}
    return {"schema":"gf-serving-benchmark-report-v1","scope":"LOCAL_CPU_SYNTHETIC_HTTP_NOT_GPU" if fixture else "OPERATOR_DECLARED_NVIDIA_ENDPOINT_CLIENT_OBSERVED_NOT_ATTESTED",
            "hardware_attested":False,"scenario_gpu_count":cfg["scenario_gpu_count"],"runtime_label":cfg["runtime_label"],"runtime_review_sha256":cfg["runtime_review_sha256"],
            "comparison_sha256":hashvalue({"workload_sha256":hashvalue(items),**comparison}),"comparison":comparison,"workload_sha256":hashvalue(items),
            "elapsed_s":elapsed,"offered_requests":n,"target_offered_rps":rate,"actual_offered_over_run_rps":n/elapsed,"successful_requests":len(ok),"achieved_requests_per_s":len(ok)/elapsed,
            "results":dict(collections.Counter(r["status"] for r in ordered)),"complete":len(ok)==n,
            "client_e2e":timing([r["e2e"] for r in ok]),"client_ttft":timing([r["ttft"] for r in ok if r["ttft"] is not None]),"client_tpot_estimate":timing([r["tpot"] for r in ok if r["tpot"] is not None]),
            "confirmed_input_tokens":ins,"confirmed_output_tokens":outs,"confirmed_input_tokens_per_s":ins/elapsed,"confirmed_output_tokens_per_s":outs/elapsed,
            "slo":{"offered_attainment":good/n,"confirmed_good":good,"goodput_per_s":good/elapsed,"met":good/n>=slo["attainment_fraction"],"limits":slo},
            "cost":{"operator_input_hourly_total_usd":cost,"elapsed_allocation_cost_usd":run_cost,"usd_per_million_confirmed_output_tokens":run_cost*1e6/outs if run_cost is not None and outs else None,"measured_bill":False},
            "notes":["Offered count includes local drops, errors, timeouts and duplicates. No retries.","Successful authoritative SSE usage only; token throughput is a confirmed lower bound, not a tokenizer measurement.","TPOT uses visible first/last text arrival, not individual engine token timestamps; buffering may distort it.","No prompts, responses, receipts, credentials or endpoint stored. Timeouts may still be running; inspect isolated serving receipts.", "GPU count and runtime/model digests are operator-declared review identifiers, not hardware attestation."]}

def compare(base,candidate):
    need(all(type(x) is dict and x.get("schema")=="gf-serving-benchmark-report-v1" for x in (base,candidate)))
    need(base["comparison"]==candidate["comparison"] and base["comparison_sha256"]==candidate["comparison_sha256"] and base["scope"]==candidate["scope"],"workload, declared hardware scenario, model and load must match")
    # Never announce improvement if loss, missing required metrics or SLO
    # failures make the comparison ambiguous. Report raw delta regardless.
    for r in (base,candidate):
        need(type(r["offered_requests"]) is int and r["offered_requests"]>0 and 0<=r["successful_requests"]<=r["offered_requests"])
        need(all(finite(r[k]) for k in ("achieved_requests_per_s","confirmed_output_tokens_per_s")))
    eligible=all(r["complete"] and r["successful_requests"]==r["offered_requests"] and r["results"]=={"succeeded":r["offered_requests"]} and r["slo"]["met"] and all(r[k]["samples"]==r["offered_requests"] for k in ("client_e2e","client_ttft","client_tpot_estimate")) for r in (base,candidate))
    eligible=eligible and base["comparison"]["cache_state"]!="uncontrolled" and base["confirmed_output_tokens"]==candidate["confirmed_output_tokens"] and base["confirmed_input_tokens"]==candidate["confirmed_input_tokens"]
    return {"schema":"gf-serving-benchmark-comparison-v1","same_reviewed_workload":True,"guard_passed":eligible,
            "request_rps_delta":candidate["achieved_requests_per_s"]-base["achieved_requests_per_s"],
            "output_tokens_per_s_delta":candidate["confirmed_output_tokens_per_s"]-base["confirmed_output_tokens_per_s"],
            "interpretation":"descriptive comparison only; repeat runs needed" if eligible else "not eligible for performance improvement claim: loss/SLO/missing metric/token-work mismatch"}


def fixture_profile(gpu_count,load="admitted"):
    need(gpu_count in PROFILES and load in ("admitted","stress"))
    n,cc,rps=PROFILES[gpu_count]
    return (n,min(cc,6),min(rps,16)) if load=="admitted" else (n,cc,rps)

def fixture_run(gpu_count,load="admitted"):
    """Actual local gateway+ServingPlane, deterministic synthetic CPU HTTP engine."""
    import contextlib
    import threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    from gateway import create_server
    from hub import Hub,Policy,WorkerPolicy
    from serving_plane import ServingPlane
    # No gateway policy is relaxed to create a favorable benchmark result.
    n,cc,rps=fixture_profile(gpu_count,load)
    model="synthetic-fixture"
    class Engine(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def response(self,raw,typ="application/json"):
            self.send_response(200);self.send_header("Content-Type",typ);self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
        def do_GET(self):
            self.response(canonical({"data":[{"id":model}]} if self.path=="/v1/models" else {}))
        def do_POST(self):
            request=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if request.get("model")!=model or not request.get("stream"):
                self.send_error(400);return
            chunks=[{"model":model,"choices":[{"index":0,"text":"one"}]},
                    {"model":model,"choices":[{"index":0,"text":" two"}]},
                    {"model":model,"choices":[{"index":0,"text":"","finish_reason":"stop"}]},
                    {"choices":[],"usage":{"prompt_tokens":6,"completion_tokens":2,"total_tokens":8}}]
            frames=[b"data: "+canonical(c)+b"\n\n" for c in chunks]+[b"data: [DONE]\n\n"]
            self.send_response(200);self.send_header("Content-Type","text/event-stream");self.send_header("Content-Length",str(sum(map(len,frames))));self.end_headers()
            for frame in frames:
                self.wfile.write(frame);self.wfile.flush();time.sleep(.005)
    with contextlib.ExitStack() as stack:
        engine=ThreadingHTTPServer(("127.0.0.1",0),Engine)
        thread=threading.Thread(target=engine.serve_forever,daemon=True);thread.start()
        stack.callback(engine.server_close);stack.callback(thread.join);stack.callback(engine.shutdown)
        hub=Hub(":memory:",{"bench":Policy(1,10000,10**9,10000,("matmul",))},{"cpu":WorkerPolicy("node","demo-cpu-bench","matmul",1<<20,1)})
        stack.callback(hub.close)
        router={"replicas":{"fixture":{"engine":"vllm","model":model,"upstream_model":model,"endpoint":f"http://127.0.0.1:{engine.server_port}","capabilities":["completion"],"max_inflight":64,"max_context":8192}}}
        plane=ServingPlane({"schema":"gf-serving-plane-v1","router":router,"tenant_policies":{"bench":{"models":[model],"daily_tokens":10**9,"minute_requests":1000,"max_inflight":64,"daily_requests":10000}},"model_limits":{model:{"context_tokens":8192,"max_output_tokens":128,"max_input_bytes":65536,"max_batch":1,"max_inflight":64}}},hub.tenants)
        stack.callback(plane.close);plane.router.refresh_health()
        token=uuid.uuid4().hex
        gateway=create_server(hub,{hashlib.sha256(token.encode()).digest():("tenant","bench")},"127.0.0.1",0,serving=plane)
        t=threading.Thread(target=gateway.serve_forever,daemon=True);t.start()
        stack.callback(gateway.server_close);stack.callback(t.join);stack.callback(gateway.shutdown)
        cfg={"schema":"gf-serving-benchmark-v1","scenario_gpu_count":gpu_count,"model":model,"model_artifact_sha256":"0"*64,"tokenizer_sha256":"0"*64,"runtime_label":"fixture","runtime_review_sha256":"0"*64,"hardware_review_sha256":"0"*64,"environment_review_sha256":"0"*64,"cache_state":"uncontrolled",
             "endpoint":f"http://127.0.0.1:{gateway.server_port}","token_env":"GF_BENCH_TOKEN","ca_file":None,"requests":n,"concurrency":cc,"offered_rps":rps,"per_request_deadline_s":10,"global_deadline_s":60,"slo":{"e2e_s":10,"ttft_s":10,"tpot_s":10,"attainment_fraction":1.0},"hourly_total_usd":None}
        result=run(cfg,token,fixture=True);result["fixture_load"]=load;return result

def read(path):
    with open(path,"rb") as f:
        raw=f.read(2*1024*1024+1)
    need(len(raw)<=2*1024*1024);return json.loads(raw)
def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest="verb",required=True)
    a=sub.add_parser("fixture");a.add_argument("--scenario",type=int,choices=PROFILES,required=True);a.add_argument("--fixture-load",choices=("admitted","stress"),default="admitted")
    a=sub.add_parser("run");a.add_argument("--config",required=True);a.add_argument("--confirm-isolated-benchmark",action="store_true")
    a=sub.add_parser("compare");a.add_argument("baseline");a.add_argument("candidate")
    args=p.parse_args(argv)
    try:
        if args.verb=="fixture":r=fixture_run(args.scenario,args.fixture_load)
        elif args.verb=="run":
            need(args.confirm_isolated_benchmark,"explicit isolated operator approval required")
            cfg=validate(read(args.config));r=run(cfg,os.environ.get(cfg["token_env"]))
        else:r=compare(read(args.baseline),read(args.candidate))
        print(json.dumps(r,sort_keys=True,indent=2,allow_nan=False))
        return 0 if r.get("complete",r.get("guard_passed")) else 2
    except Exception:
        print("Benchmark refused/unavailable; inspect reviewed configuration and isolated serving receipts.",file=sys.stderr);return 1
if __name__=="__main__":raise SystemExit(main())

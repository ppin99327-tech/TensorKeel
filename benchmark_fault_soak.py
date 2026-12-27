"""Bounded 128 logical GPU slot soak, actual HTTP/CPU; injected domain faults only."""
import argparse,collections,concurrent.futures,dataclasses,hashlib,json,math,os,sys,tempfile,threading,time,traceback,urllib.error,urllib.request,uuid
from pathlib import Path
from hub import Hub
from gateway import create_server
from broker import CPUBackend
sys.path.insert(0,str(Path(__file__).resolve().parent/"tests"))
from test_scale128 import policies,config,sample

MAX_ROUNDS=2048
DEFAULT_MAX_SECONDS=900

class SoakGuardError(RuntimeError):
    """The safety budget was exhausted before acceptance completed."""

class SoakBudget:
    def __init__(self,rounds,min_seconds,max_rounds=MAX_ROUNDS,max_seconds=DEFAULT_MAX_SECONDS,clock=time.monotonic):
        if not 6<=rounds<=max_rounds<=MAX_ROUNDS or not 0<=min_seconds<=600 or not min_seconds<max_seconds<=1800:
            raise ValueError("require 6 <= rounds <= max_rounds <= 2048, 0 <= min_seconds <= 600, and min_seconds < max_seconds <= 1800")
        self.rounds=rounds;self.min_seconds=min_seconds;self.max_rounds=max_rounds;self.max_seconds=max_seconds;self.clock=clock
        self.started=clock();self.workload_started=None
    def begin_workload(self):
        self.check_deadline();self.workload_started=self.clock()
    def elapsed(self):
        return 0.0 if self.workload_started is None else self.clock()-self.workload_started
    def check_deadline(self):
        remaining=self.max_seconds-(self.clock()-self.started)
        if remaining<=0:raise SoakGuardError("max_seconds deadline exhausted before acceptance finished")
        return remaining
    def next_round(self,completed,verified_elapsed):
        self.check_deadline()
        if self.workload_started is None:raise RuntimeError("workload has not started")
        if completed>=self.rounds and verified_elapsed>=self.min_seconds:return False
        if completed>=self.max_rounds:raise SoakGuardError("max_rounds exhausted before minimum workload duration/rounds reached")
        return True

def fault_round(step):
    # Preserve the original rounds 3/5 and repeat every 16 rounds thereafter.
    return step in (3,5) or step>=19 and (step-3)%16==0

def result_metrics(phases,latencies,elapsed):
    jobs=sum(p["jobs"] for p in phases);ordered=sorted(latencies)
    return {"verified_rounds":len(phases),"distinct_jobs":jobs,
            "duplicate_submissions_and_completion_receipts_verified":jobs,"cross_tenant_reads_rejected":jobs,
            "verified_jobs_per_s":round(jobs/elapsed,3) if elapsed>0 else None,
            "p95_client_latency_s":round(ordered[math.ceil(.95*len(ordered))-1],3) if ordered else None,
            "latency_samples":len(ordered),"compound_fault_rounds":sum(bool(p["affected_slots"]) for p in phases),
            "fault_recoveries_measured":sum(p["fault_recovery_s"] is not None for p in phases),
            "max_fault_recovery_s":max((p["fault_recovery_s"] for p in phases if p["fault_recovery_s"] is not None),default=None)}

def run(rounds=8,min_seconds=60,pg_dsn=None,*,max_rounds=MAX_ROUNDS,max_seconds=DEFAULT_MAX_SECONDS):
    budget=SoakBudget(rounds,min_seconds,max_rounds,max_seconds)
    t,raw=policies();names=list(raw);node_info={n["node"]:n for n in config()["nodes"]}
    w={k:dataclasses.replace(v,batch_size=1,rack="rack-"+str(i//32),power_domain="feed-"+str(i//16)) for i,(k,v) in enumerate(raw.items())}
    slots={k:w[k].allowed_uuids[i%8] for i,k in enumerate(names)}
    observers={"observer":{"gpu":list(slots.values()),"node":sorted({v.node for v in w.values()}),"rack":sorted({v.rack for v in w.values()}),"power_domain":sorted({v.power_domain for v in w.values()})}}
    tokens={k:"soak-fixture-"+uuid.uuid4().hex for k in [*names,*t,"admin","observer"]}
    principals={hashlib.sha256(v.encode()).digest():("worker",k) if k in w else ("tenant",k) if k in t else ("hardware_observer" if k=="observer" else "admin",k) for k,v in tokens.items()}
    sessions={k:str(uuid.uuid4()) for k in names};alive=[0,1,2]
    phases=[];latencies=[];counts=collections.Counter();expected_jobs=set();workload_elapsed=0.0
    scope_description="actual localhost HTTP and CPU exact matrix jobs, three shared logical Hubs; "+("actual PostgreSQL ledger" if pg_dsn else "SQLite test ledger")+"; injected logical GPU/node/memory/power/rack events, no physical hardware/GPU/network failure"
    def report_result(passed,error=None):
        return {"scope":scope_description,"real_elapsed_s":round(workload_elapsed,3),"overall_elapsed_s":round(time.monotonic()-budget.started,3),
                "min_rounds":rounds,"min_seconds":min_seconds,"max_rounds":max_rounds,"max_seconds":max_seconds,"workers":128,
                **result_metrics(phases,latencies,workload_elapsed),"distinct_workers_completed":len(counts),"phases":phases,
                "final_ledger_reconciled":passed,"passed":passed, "error":error}
    with tempfile.TemporaryDirectory(prefix="tensor-keel-fault-soak-") as td:
        hubs=[Hub(str(Path(td)/"ledger"),t,w,shared_sqlite_test=not pg_dsn,pg_dsn=pg_dsn,pg_reuse_seconds=0,observers=observers,retry_pure_matmul=1,timeout=120,max_run=300) for _ in range(3)]
        servers=[create_server(h,principals,"127.0.0.1",0) for h in hubs]
        threads=[threading.Thread(target=s.serve_forever,daemon=True) for s in servers]
        for th in threads:th.start()
        def call(i,role,path,body=None,idem=None):
            headers={"Authorization":"Bearer "+tokens[role],"Content-Type":"application/json"}
            if idem:headers["Idempotency-Key"]=idem
            req=urllib.request.Request(f"http://127.0.0.1:{servers[alive[i%len(alive)]].server_port}"+path,data=json.dumps(body).encode() if body is not None else None,headers=headers)
            try:
                with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=min(30,budget.check_deadline())) as r:
                    result=json.load(r)
            except (TimeoutError,urllib.error.URLError):
                budget.check_deadline()
                raise
            budget.check_deadline();return result
        def worker(i,k,path,body,session=None):return call(i,k,"/worker/"+path,{"session":session or sessions[k],**body})
        def report(k):
            info=node_info[w[k].node];return sample(slots[k],info["model_fixture"],info["total_mib_fixture"])
        def register(x):
            i,k=x;assert worker(i,k,"register",{"physical_id":slots[k],"telemetry":report(k)})["state"]=="ready"
        def reject(fn,codes=(400,409,403)):
            try:fn()
            except urllib.error.HTTPError as exc:
                if exc.code in codes:budget.check_deadline();return
                raise
            raise AssertionError("fenced request unexpectedly accepted")
        def finish(i,k,b):
            out=CPUBackend().batch([j["payload"] for j in b["jobs"]])
            data={"lease":b["lease"],"outcomes":[{"id":j["id"],"status":"succeeded","result":r} for j,r in zip(b["jobs"],out)],"elapsed":0}
            return data
        def stop_hub(i):
            alive.remove(i);servers[i].shutdown();servers[i].server_close();threads[i].join(10);hubs[i].close();hubs[i]=None
        try:
            with concurrent.futures.ThreadPoolExecutor(16) as ex:
                list(ex.map(register,enumerate(names)))
                budget.begin_workload();step=0
                while budget.next_round(step,workload_elapsed):
                    tick=time.monotonic();step+=1;round_latencies=[];round_counts=collections.Counter()
                    list(ex.map(lambda x:worker(x[0],x[1],"heartbeat",{"telemetry":report(x[1])}),enumerate(names)))
                    def submit(x):
                        i,k=x;tenant="research" if i%2==0 else "inference";key=f"round-{step}-{i}";v=step+i+1
                        body={"profile":"matmul","payload":{"op":"matmul","a":[[v]],"b":[[3]]}}
                        at=time.monotonic();jid=call(i,tenant,"/v1/jobs",body,key)["id"]
                        assert call(i+1,tenant,"/v1/jobs",body,key)["id"]==jid
                        return jid,(tenant,key,body,v,at)
                    jobs=dict(ex.map(submit,enumerate(names)));assert len(jobs)==128 and not expected_jobs.intersection(jobs);expected_jobs.update(jobs)
                    def claim(x):
                        i,k=x;b=worker(i,k,"claim",{"poll_id":f"round-{step}","wait_seconds":5});assert b["lease"] and len(b["jobs"])==1;return k,b
                    batches=dict(ex.map(claim,enumerate(names)))
                    assert len({b["lease"] for b in batches.values()})==128
                    assert {j["id"] for b in batches.values() for j in b["jobs"]}==set(jobs)
                    affected=set();incidents=[];fenced=[];retries=0;overlap_refused=False;fault_started=None;retry_elapsed=None
                    if fault_round(step):
                        # Overlapping node and feed, disjoint network and GPU; all explicit observer events.
                        shift=0 if step==3 else 64 if step==5 else 64*((step//16)%2)
                        selectors=[("node",w[names[shift]].node,"host_memory_uncorrectable"),("power_domain",w[names[shift]].power_domain,"power_lost"),
                                   ("rack",w[names[(shift+32)%128]].rack,"rack_network_down"),("gpu",slots[names[(shift+64)%128]],"gpu_ecc_uncorrectable")]
                        fault_started=time.monotonic()
                        for n,(scope,value,code) in enumerate(selectors):
                            subset={k for k in names if (slots[k] if scope=="gpu" else getattr(w[k],scope))==value};affected|=subset
                            body={"event_id":f"round-{step}-fault-{n}","scope":scope,"target":value,"code":code,"detail":"synthetic accepted fault observation"}
                            row=call(n,"observer","/hardware/event",body);assert row["affected_slots"]==len(subset)
                            assert call(n+1,"observer","/hardware/event",body)["duplicate"] is True
                            incidents.append(row["id"])
                        assert len(affected)==49
                        if step==3:stop_hub(0)
                        health=call(0,"admin","/admin/summary")["workers"]
                        assert {x["id"] for x in health if x["state"]=="quarantined"}==affected
                        for i,k in enumerate(sorted(affected)):
                            reject(lambda:worker(i,k,"finish",finish(i,k,batches[k])));fenced.append(k)
                        # One of two intersecting incidents cleared is insufficient for recovery.
                        assert call(0,"admin","/admin/fault-clear",{"id":incidents[0],"reason":"fixture node repaired","verified":True})["closed"]
                        reject(lambda:call(1,"admin","/admin/recover-worker",{"worker":names[shift],"reason":"fixture inspection","old_process_stopped":True}));overlap_refused=True
                    survivors=[k for k in names if k not in affected]
                    def complete(x):
                        i,k,b=x;data=finish(i,k,b)
                        assert worker(i,k,"finish",data)["accepted"]
                        assert worker(i+1,k,"finish",data)["duplicate"]
                        for j in b["jobs"]:
                            jid=j["id"];tenant,key,body,v,at=jobs[jid]
                            result=call(i,tenant,"/v1/jobs/"+jid)
                            assert result["status"]=="succeeded" and result["result"]==[[3*v]]
                            assert result["attempts"]==(2 if jid in retried_ids else 1)
                            assert call(i+1,tenant,"/v1/jobs",body,key)["id"]==jid
                            other="inference" if tenant=="research" else "research"
                            reject(lambda:call(i,other,"/v1/jobs/"+jid),codes=(404,))
                            round_latencies.append(time.monotonic()-at)
                        return k,len(b["jobs"])
                    retried_ids={j["id"] for k in affected for j in batches[k]["jobs"]}
                    for k,n in ex.map(complete,[(i,k,batches[k]) for i,k in enumerate(survivors)]):round_counts[k]+=n
                    if affected:
                        # Pure deterministic matrix tasks alone may be retried once.
                        reruns=[]
                        for i,k in enumerate(survivors[:len(affected)]):
                            b=worker(i,k,"claim",{"poll_id":f"retry-{step}","wait_seconds":5});assert b["lease"] and len(b["jobs"])==1;reruns.append((i,k,b))
                        assert {j["id"] for _,_,b in reruns for j in b["jobs"]}==retried_ids
                        for k,n in ex.map(complete,reruns):round_counts[k]+=n;retries+=n
                        retry_elapsed=time.monotonic()-fault_started
                        for fid in incidents[1:]:assert call(0,"admin","/admin/fault-clear",{"id":fid,"reason":"fixture all dependencies reviewed","verified":True})["closed"]
                        for i,k in enumerate(sorted(affected)):
                            old=sessions[k]
                            r=call(i,"admin","/admin/recover-worker",{"worker":k,"reason":"fixture old execution fenced","old_process_stopped":True});assert r["fresh_registration_required"]
                            reject(lambda:worker(i,k,"claim",{"poll_id":f"old-{step}","wait_seconds":0},session=old))
                            sessions[k]=str(uuid.uuid4());register((i,k))
                    summary=call(0,"admin","/admin/summary")["workers"]
                    assert len(summary)==128 and all(x["state"]=="ready" for x in summary)
                    assert len(round_latencies)==128
                    verified_at=time.monotonic();workload_elapsed=budget.elapsed()
                    latencies.extend(round_latencies);counts.update(round_counts)
                    phases.append({"round":step,"jobs":128,"duration_s":round(verified_at-tick,3),"affected_slots":len(affected),"stale_completions_rejected":len(fenced),"pure_retries":retries,"overlap_recovery_refused":overlap_refused,"live_hubs":len(alive),"fault_recovery_s":round(verified_at-fault_started,3) if fault_started is not None else None,"fault_retry_results_verified_s":round(retry_elapsed,3) if retry_elapsed is not None else None})
                    print(json.dumps(phases[-1]),file=sys.stderr,flush=True)
                assert workload_elapsed>=min_seconds and len(phases)>=rounds,"minimum verified workload duration/rounds not reached"
            assert len(expected_jobs)==len(phases)*128
            actual=call(0,"admin","/admin/worker-completions")["completed"];assert actual==dict(counts) and len(counts)==128 and sum(counts.values())==len(expected_jobs)
            budget.check_deadline()
            return report_result(True)
        except Exception as exc:
            return report_result(False,{"type":type(exc).__name__,"message":str(exc),"location":traceback.extract_tb(exc.__traceback__)[-1].lineno,"attempted_round":step if 'step' in locals() else None})
        finally:
            for i in list(alive):stop_hub(i)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--rounds",type=int,default=8);p.add_argument("--min-seconds",type=int,default=60);p.add_argument("--max-rounds",type=int,default=MAX_ROUNDS);p.add_argument("--max-seconds",type=int,default=DEFAULT_MAX_SECONDS);p.add_argument("--real-pg",action="store_true");p.add_argument("--confirm-disposable-pg",action="store_true");p.add_argument("--output",type=Path)
    a=p.parse_args()
    if a.real_pg:
        if not a.confirm_disposable_pg or not os.environ.get("GPU_FABRIC_TEST_PG_DSN"):p.error("explicit disposable PG DSN required")
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:r=run(a.rounds,a.min_seconds,dsn,max_rounds=a.max_rounds,max_seconds=a.max_seconds)
    else:r=run(a.rounds,a.min_seconds,max_rounds=a.max_rounds,max_seconds=a.max_seconds)
    if a.output:a.output.write_text(json.dumps(r,indent=2)+"\n")
    print(json.dumps(r,indent=2))
    return 0 if r["passed"] else 1
if __name__=="__main__":sys.exit(main())

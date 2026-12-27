"""Repeated localhost HTTP workload, 128 synthetic GPU slots, real CPU reference computation.
No real NVIDIA hardware, PostgreSQL or Kubernetes. Test-only Hub outage at a lease boundary.
"""
import collections,concurrent.futures,dataclasses,hashlib,json,math,os,tempfile,threading,time,uuid,urllib.request,urllib.error
from hub import Hub
from broker import CPUBackend
from gateway import create_server
from worker import Client
import sys
sys.path.insert(0,"tests")
from test_scale128 import policies,config,sample

def run(rounds=4,pg_dsn=None,blob_store=None,*,continuous_heartbeats=None):
    if continuous_heartbeats is None:continuous_heartbeats=blob_store is not None
    t,w=policies();w={k:dataclasses.replace(v,batch_size=1) for k,v in w.items()}
    nodes={v["node"]:v for v in config()["nodes"]};names=list(w);keys={k:"test-only-key-"+k+"-1234" for k in names}
    for tenant in t:keys[tenant]="test-only-tenant-"+tenant+"-1234"
    keys["admin"]="test-only-administrator-1234"
    principals={hashlib.sha256(v.encode()).digest():("worker",k) if k in w else ("admin","admin") if k=="admin" else ("tenant",k) for k,v in keys.items()}
    p={"profile":"matmul","payload":{"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}}
    sessions={k:str(uuid.uuid4()) for k in names};slots={k:w[k].allowed_uuids[i%8] for i,k in enumerate(names)}
    with tempfile.TemporaryDirectory() as d:
        h=[Hub(os.path.join(d,"ledger"),t,w,shared_sqlite_test=not pg_dsn,pg_dsn=pg_dsn,pg_reuse_seconds=30 if pg_dsn else 0,blob_store=blob_store) for _ in range(3)]
        servers=[create_server(x,principals,"127.0.0.1",0) for x in h]
        threads=[threading.Thread(target=s.serve_forever,daemon=True) for s in servers]
        for x in threads:x.start()
        alive=[0,1,2]
        live_lock=threading.Lock();hb_stop=threading.Event();hb_errors=[];hb_cycles=[];hb_thread=None
        counts=collections.Counter();latencies=[];stopped=False
        def worker(i,k,path,data):
            c=Client("http://127.0.0.1:"+str(servers[i].server_port),keys[k])
            try:return c.post("/worker/"+path,{"session":sessions[k],**data})
            except urllib.error.HTTPError as e:
                try:reason=json.loads(e.read(4096)).get("error","unclassified")
                except Exception:reason="unclassified"
                raise RuntimeError(f"synthetic worker {k} {path} HTTP {e.code}: {str(reason)[:160]}") from e
        def tenant_call(i,role,path,body=None,idem=None):
            headers={"Authorization":"Bearer "+keys[role]}
            if body is not None:headers["Content-Type"]="application/json"
            if idem:headers["Idempotency-Key"]=idem
            req=urllib.request.Request("http://127.0.0.1:"+str(servers[i].server_port)+path,data=json.dumps(body).encode() if body is not None else None,headers=headers)
            with urllib.request.urlopen(req,timeout=10) as r:return json.load(r)
        def report(k):
            n=nodes[w[k].node]
            return sample(slots[k],n["model_fixture"],n["total_mib_fixture"])
        def heartbeat_one(x):
            i,k=x
            with live_lock:targets=tuple(alive)
            dest=targets[i%len(targets)]
            try:worker(dest,k,"heartbeat",{"telemetry":report(k)})
            except (OSError,urllib.error.URLError):
                # The only authorized retry is heartbeat to a different live
                # gateway after the scheduled fixture gateway loss.
                with live_lock:current=tuple(alive)
                if dest in current or not current:raise
                worker(current[i%len(current)],k,"heartbeat",{"telemetry":report(k)})
        def heartbeats():
            try:
                with concurrent.futures.ThreadPoolExecutor(16) as hb_ex:
                    while not hb_stop.is_set():
                        tick=time.monotonic()
                        list(hb_ex.map(heartbeat_one,enumerate(names)))
                        hb_cycles.append(round(time.monotonic()-tick,3))
                        hb_stop.wait(max(0,3-(time.monotonic()-tick)))
            except Exception as e:
                hb_errors.append(str(e));hb_stop.set()
        start=time.monotonic()
        try:
            with concurrent.futures.ThreadPoolExecutor(16 if pg_dsn else 64) as ex:
                assert all(r["state"]=="ready" for r in ex.map(lambda x:worker(x[0]%3,x[1],"register",{"physical_id":slots[x[1]],"telemetry":report(x[1])}),enumerate(names)))
                if continuous_heartbeats:
                    hb_thread=threading.Thread(target=heartbeats,name="fixture-heartbeats",daemon=True);hb_thread.start()
                for step in range(rounds):
                    if hb_errors:raise RuntimeError("worker heartbeat failure: "+hb_errors[0])
                    start_round=time.monotonic()
                    # All submit/claim/finish/query through actual separate HTTP servers.
                    def submit(x):
                        i,k=x;role="research" if i%2==0 else "inference"
                        req=f"round-{step}-{i}";tick=time.monotonic()
                        jid=tenant_call(alive[i%len(alive)],role,"/v1/jobs",p,req)["id"]
                        assert tenant_call(alive[(i+1)%len(alive)],role,"/v1/jobs",p,req)["id"]==jid
                        return jid,role,tick
                    jobs=dict((j,(role,tick)) for j,role,tick in ex.map(submit,enumerate(names)))
                    b=list(ex.map(lambda x:worker(alive[x[0]%len(alive)],x[1],"claim",{"poll_id":f"poll-{step}","wait_seconds":5}),enumerate(names)))
                    assert len({q["lease"] for q in b})==128 and None not in [q["lease"] for q in b]
                    assert {j["id"] for q in b for j in q["jobs"]}==set(jobs)
                    if step==1:
                        # Lose one gateway after assignment, preserve the shared SQLite ledger and work leases.
                        with live_lock:alive.remove(0)
                        servers[0].shutdown();servers[0].server_close();threads[0].join();h[0].close();h[0]=None;stopped=True
                    def finish(x):
                        i,k=x;q=b[i];v=CPUBackend().batch([j["payload"] for j in q["jobs"]])
                        data={"lease":q["lease"],"outcomes":[{"id":j["id"],"status":"succeeded","result":r} for j,r in zip(q["jobs"],v)],"elapsed":0}
                        assert worker(alive[i%len(alive)],k,"finish",data)["accepted"]
                        assert worker(alive[(i+1)%len(alive)],k,"finish",data)["duplicate"]
                        for j in q["jobs"]:
                            jid=j["id"];role,tick=jobs[jid]
                            result=tenant_call(alive[i%len(alive)],role,"/v1/jobs/"+jid)
                            assert result["result"]==[[19,22],[43,50]] and result["attempts"]==1
                            latencies.append(time.monotonic()-tick)
                        return k,len(q["jobs"])
                    for k,n in ex.map(finish,enumerate(names)):counts[k]+=n
                    if step+1<rounds and not continuous_heartbeats:
                        list(ex.map(lambda x:worker(alive[x[0]%len(alive)],x[1],"heartbeat",{"telemetry":report(x[1])}),enumerate(names)))
                    print(f"round {step+1}: 128 results, {time.monotonic()-start_round:.2f}s",file=__import__("sys").stderr)
            if hb_thread:
                hb_stop.set();hb_thread.join(timeout=30)
                if hb_thread.is_alive():raise RuntimeError("fixture heartbeat shutdown timeout")
                if hb_errors:raise RuntimeError("worker heartbeat failure: "+hb_errors[0])
                assert hb_cycles,"continuous heartbeat fixture did not run"
            actual=tenant_call(alive[0],"admin","/admin/worker-completions")["completed"]
            assert actual==dict(counts) and len(counts)==128 and sum(counts.values())==128*rounds
            values=sorted(latencies)
            return {"scope":("localhost HTTP and real shared PostgreSQL" if pg_dsn else "localhost HTTP and shared SQLite")+(" and actual configured object store" if blob_store else "")+"; synthetic GPU telemetry and actual CPU matrix result; not physical GPU, K8s or PG primary failover","rounds":rounds,"workers":128,"confirmed_worker_coverage":len(counts),"jobs":sum(counts.values()),"duplicate_submissions_and_receipts_verified":sum(counts.values()),"gateway_stopped_between_claim_and_finish":stopped,"continuous_worker_heartbeats":bool(continuous_heartbeats),"heartbeat_cycles":len(hb_cycles),"max_heartbeat_cycle_s":max(hb_cycles) if hb_cycles else None,"client_latency_p95_s":round(values[math.ceil(.95*len(values))-1],3),"elapsed_s":round(time.monotonic()-start,3)}
        finally:
            hb_stop.set()
            if hb_thread and hb_thread.is_alive():hb_thread.join(timeout=30)
            for i in alive:servers[i].shutdown();servers[i].server_close();threads[i].join()
            for x in h:
                if x:x.close()
if __name__=="__main__":
    import argparse
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--real-pg",action="store_true");parser.add_argument("--rounds",type=int,default=4);parser.add_argument("--confirm-disposable-pg",action="store_true");args=parser.parse_args()
    if not 2<=args.rounds<=4:parser.error("2..4 rounds required")
    if args.real_pg:
        if not args.confirm_disposable_pg or not os.environ.get("GPU_FABRIC_TEST_PG_DSN"):parser.error("explicit disposable database and DSN required")
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as target:print(json.dumps(run(args.rounds,target),indent=2))
    else:print(json.dumps(run(args.rounds),indent=2))

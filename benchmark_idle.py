"""Local SQLite control-plane workload only; no real GPU, HTTP, Kubernetes or PostgreSQL.
Run in a fresh interpreter as: python benchmark_idle.py --mode long
For true historical baseline, python benchmark_idle.py --mode short --source ../gpu-fabric-application-v0.7
"""
import argparse,time,sys,threading,uuid,json,concurrent.futures
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument("--mode",choices=["short","long"],required=True);p.add_argument("--source",default=".");p.add_argument("--workers",type=int,default=16);p.add_argument("--seconds",type=float,default=5);a=p.parse_args()
sys.path.insert(0,str(Path(a.source).resolve()))
from hub import Hub,Policy,WorkerPolicy
h=Hub(":memory:",{"t":Policy(1,1000,10**9,10**6,("matmul",))},{str(i):WorkerPolicy("n"+str(i),"demo-cpu-"+str(i),"matmul",10**6,1) for i in range(a.workers)},timeout=30)
sessions={}
for i in range(a.workers):
    k=str(i);sessions[k]=str(uuid.uuid4());h.register(k,sessions[k],"demo-cpu-"+k)
n={"begin":0,"claims":0}
def tr(stmt):
    if stmt=="BEGIN IMMEDIATE":n["begin"]+=1
    if stmt.startswith("SELECT * FROM batches WHERE worker="):n["claims"]+=1
h.db.set_trace_callback(tr)
barrier=threading.Barrier(a.workers+1)
end=[0.0]
def work(k):
    barrier.wait()
    while time.monotonic()<end[0]:
        if a.mode=="long":
            h.claim_wait(k,sessions[k],str(uuid.uuid4()),max(0,min(5,int(end[0]-time.monotonic()+.5))))
            if end[0]-time.monotonic()<.5:break
        else:
            h.claim(k,sessions[k],str(uuid.uuid4()))
            time.sleep(.25)
with concurrent.futures.ThreadPoolExecutor(a.workers) as ex:
    fs=[ex.submit(work,k) for k in sessions]
    start=time.monotonic();end[0]=start+a.seconds;barrier.wait()
    for f in fs:f.result()
elapsed=time.monotonic()-start
print(json.dumps(dict(mode=a.mode,workers=a.workers,target_seconds=a.seconds,elapsed_s=round(elapsed,3),claim_db_checks=n["claims"],db_begin_count=n["begin"],scope="local in-memory SQLite, idle workers, no HTTP/GPU/PG"),ensure_ascii=False))
h.close()

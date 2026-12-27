"""HTTP end-to-end control-plane simulation; GPU data and compute paths are explicitly simulated."""
import json,uuid,tempfile,os,time,threading,concurrent.futures,hashlib
import sys
sys.path.insert(0,"tests")
from test_scale128 import policies,config,sample,P
from hub import Hub
from worker import Client
from gateway import create_server
from broker import CPUBackend
def main():
    t,w=policies();nodes={n["node"]:n for n in config()["nodes"]};names=list(w)
    passwords={k:"simulation-only-long-token-"+k for k in names}
    principals={hashlib.sha256(v.encode()).digest():("worker",k) for k,v in passwords.items()}
    with tempfile.TemporaryDirectory() as d:
        h=[Hub(os.path.join(d,"db"),t,w,shared_sqlite_test=True) for i in range(3)]
        servers=[create_server(x,principals,"127.0.0.1",0) for x in h]
        threads=[threading.Thread(target=s.serve_forever,daemon=True) for s in servers]
        for t0 in threads:t0.start()
        ses={k:str(uuid.uuid4()) for k in names}
        start=time.monotonic()
        def call(i,k,path,data):
            client=Client("http://127.0.0.1:"+str(servers[i%3].server_port),passwords[k])
            return client.post("/worker/"+path,{"session":ses[k],**data})
        try:
            with concurrent.futures.ThreadPoolExecutor(64) as ex:
                tasks=[]
                for i,k in enumerate(names):
                    uid=w[k].allowed_uuids[7-(i%8)];node=nodes[w[k].node]
                    tasks.append(ex.submit(call,i,k,"register",{"physical_id":uid,"telemetry":sample(uid,node["model_fixture"],node["total_mib_fixture"])}))
                for f in tasks:assert f.result()["state"]=="ready"
                registered=time.monotonic()
                jobs=[h[i%3].submit("research" if i%2==0 else "inference","matmul",P,str(i)) for i in range(128)]
                polls=[ex.submit(call,i,k,"claim",{"poll_id":"test-poll","wait_seconds":5}) for i,k in enumerate(names)]
                batches=[f.result() for f in polls]
                assert len({b["lease"] for b in batches})==128 and None not in [b["lease"] for b in batches]
                assert set(jobs)=={j["id"] for b in batches for j in b["jobs"]}
                leased=time.monotonic()
                # Finish every job through a different control-plane gateway.
                tasks=[]
                for i,(k,b) in enumerate(zip(names,batches)):
                    values=CPUBackend().batch([j["payload"] for j in b["jobs"]])
                    tasks.append(ex.submit(call,i+1,k,"finish",{"lease":b["lease"],"outcomes":[{"id":j["id"],"status":"succeeded","result":r} for j,r in zip(b["jobs"],values)],"elapsed":0}))
                for f in tasks:assert f.result()["accepted"]
            passed=sum(h[2].get("research" if i%2==0 else "inference",j)["result"]==[[6]] for i,j in enumerate(jobs))
            assert passed==128
            print(json.dumps(dict(workers=128,gateways=3,http_registration=128,http_claim=128,http_finish=128,cpu_reference_results=passed,client_threads=64,local_http_registration_s=round(registered-start,3),local_queue_dispatch_s=round(leased-registered,3),local_total_s=round(time.monotonic()-start,3),scope="localhost HTTP, shared SQLite, simulated GPU telemetry; not GPU/K8s/PG benchmark"),ensure_ascii=False))
        finally:
            for s in servers:s.shutdown();s.server_close()
            for t0 in threads:t0.join()
            for x in h:x.close()
if __name__=="__main__":main()

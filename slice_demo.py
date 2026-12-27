"""Run one local CPU card-fixture with four separately spawned software slices.

Actual HTTP, durable SQLite ledger and isolated child processes; no GPU,
network outside loopback, customer payloads, model weights or cloud usage.
"""
import argparse
import hashlib
import json
import tempfile
import threading
import urllib.request
import urllib.error
from pathlib import Path
from unittest.mock import patch
from gateway import create_server
from hub import Hub,Policy,WorkerPolicy
from slice_executor import SliceExecutor
from worker import Client,Worker
from software_slices import MIB

P={"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}
NAMES=("alpha","beta","gamma","delta")


def layout():
    return {"device_total_mib":10,"reserve_mib":2,"slices":[{"id":n+"-slice","tenant":n,"memory_mib":2,"max_units":8,"max_jobs":1} for n in NAMES]}


def run(failure=False):
    with tempfile.TemporaryDirectory(prefix="gf-slice-lab-") as d:
        cfg=layout();tenants={n:Policy(1,100,20*MIB,10000,("matmul",),software_slice_only=True) for n in NAMES}
        physical="demo-cpu-four-slices"
        h=Hub(str(Path(d)/"ledger.db"),tenants,{"parent":WorkerPolicy("fixture",physical,"matmul",8*MIB,8,software_slices=cfg)})
        keys={n:"disposable-local-slice-token-"+n for n in (*NAMES,"parent")}
        principals={hashlib.sha256(v.encode()).digest():("worker" if k=="parent" else "tenant",k) for k,v in keys.items()}
        server=create_server(h,principals,"127.0.0.1",0);t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
        executor=SliceExecutor(cfg,"cpu",physical,timeout=15);url=f"http://127.0.0.1:{server.server_port}"
        w=Worker(Client(url,keys["parent"]),executor,physical)
        def call(n,path,body=None,idem=None):
            headers={"Authorization":"Bearer "+keys[n]}
            if body is not None:headers.update({"Content-Type":"application/json","Idempotency-Key":idem})
            with urllib.request.urlopen(urllib.request.Request(url+path,headers=headers,data=json.dumps(body).encode() if body is not None else None),timeout=8) as r:return json.load(r)
        def submit(n,k):return call(n,"/v1/jobs",{"profile":"matmul","payload":P},k)["id"]
        def get(n,j):return call(n,"/v1/jobs/"+j)
        try:
            w.register()
            first={n:submit(n,"one") for n in NAMES}
            assert w.step()
            assert all(get(n,j)["result"]==[[19,22],[43,50]] for n,j in first.items())
            distinct=len({x["pid"] for x in executor.last_run.values()})
            assert distinct==4
            assert all(submit(n,"one")==j for n,j in first.items())
            denied=0
            for n in NAMES:
                for other,j in first.items():
                    if n==other:continue
                    try:get(n,j)
                    except urllib.error.HTTPError as e:
                        assert e.code==404;e.close();denied+=1
                    else:raise AssertionError("cross-tenant read")
            report={"scope":"CPU_SOFTWARE_SLICE_LOCAL_FIXTURE","physical_gpu_verified":False,
                    "physical_workers":1,"configured_software_slices":4,"distinct_child_processes":distinct,
                    "initial_correct_receipts":4,"idempotent_receipts":4,"cross_tenant_denials":denied,
                    "slice_budget_mib_each":2,"device_fixture_total_mib":10,"fixture_reserve_mib":2,
                    "hardware_isolation":False,"arbitrary_cuda_containers_supported":False,
                    "failure_injected":failure}
            if failure:
                new={n:submit(n,"fault") for n in NAMES};spawn=executor._spawn
                def kill_one(s):
                    p=spawn(s)
                    if s.id=="alpha-slice":p.kill()
                    return p
                with patch.object(executor,"_spawn",side_effect=kill_one):assert w.step()
                assert get("alpha",new["alpha"])["status"]=="failed"
                assert all(get(n,new[n])["result"]==[[19,22],[43,50]] for n in NAMES if n!="alpha")
                recovered=submit("alpha","recovery");assert w.step()
                assert get("alpha",recovered)["result"]==[[19,22],[43,50]]
                report.update(actual_disposable_child_killed=1,other_slices_completed_after_child_failure=3,recovered_slice_jobs=1)
            report["scope_note"]="CPU proof of software process boundaries and logical reservations only; no GPU allocator/SM/fault or sustained performance proof."
            return report
        finally:
            server.shutdown();server.server_close();t.join();h.close()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--inject-local-child-failure",action="store_true");a=p.parse_args()
    print(json.dumps(run(a.inject_local_child_failure),indent=2))

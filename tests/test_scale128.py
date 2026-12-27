"""Tests synthetic GPU UUID/telemetry only, no NVIDIA driver calls."""
import json,unittest,uuid,tempfile,os,concurrent.futures,time
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError,CPUBackend
from deploy.inventory import generate
from deploy.ha import ha_pool
from pathlib import Path
P={"op":"matmul","a":[[2]],"b":[[3]]}
def config():
    return json.loads(Path("deploy/inventory.128.simulation.json").read_text())
def policies():
    c=generate(config(),allow_simulation=True);t={}
    for k,r in c["tenants"].items():
        d=dict(r);d.pop("token_env");d["profiles"]=tuple(d["profiles"]);t[k]=Policy(**d)
    w={}
    for k,r in c["workers"].items():
        d=dict(r);d.pop("token_env");w[k]=WorkerPolicy(**d)
    return t,w
def sample(uid,model="NVIDIA H100 fixture",mem=81920):return dict(uuid=uid,model=model,driver="simulated",mig="Disabled",total_mib=mem,free_mib=mem-1024,temperature_c=60,util_pct=5)
def finish(h,w,s,b):
    results=CPUBackend().batch([j["payload"] for j in b["jobs"]])
    return h.finish(w,s,b["lease"],[{"id":j["id"],"status":"succeeded","result":r} for j,r in zip(b["jobs"],results)],0)
class Enterprise(unittest.TestCase):
    def test_generate_128_and_ha_manifests(self):
        with self.assertRaises(ValueError):generate(config())
        c=generate(config(),allow_simulation=True);self.assertEqual(len(c["workers"]),128)
        m=ha_pool("gpu-fabric","hub","worker",c,"token","pg",True,"storage")
        workers=[o for o in m["items"] if o["kind"]=="Deployment" and o["metadata"]["name"]!="gf-hub"]
        self.assertEqual(len(workers),128)
        for o in workers:
            pod=o["spec"]["template"]["spec"];self.assertEqual(pod["containers"][0]["resources"]["limits"]["nvidia.com/gpu"],1);self.assertEqual(pod["nodeSelector"]["nvidia.com/mig.strategy"],"none")
        with self.assertRaises(ValueError):generate({"nodes":config()["nodes"][:1],"tenants":config()["tenants"]},min_gpus=128)
    def test_duplicate_inventory_rejected(self):
        c=config();c["nodes"][1]["uuids"][0]=c["nodes"][0]["uuids"][0]
        with self.assertRaises(ValueError):generate(c,allow_simulation=True)
    def test_dynamic_uuid_assignment_and_quarantine(self):
        t,w=policies();now=[1000];h=Hub(":memory:",t,w,clock=lambda:now[0],timeout=5)
        try:
            ids=list(w);a,b=ids[:2];u,v=w[a].allowed_uuids[:2]
            sa,sb=str(uuid.uuid4()),str(uuid.uuid4())
            h.register(a,sa,v,sample(v))
            with self.assertRaises(BrokerError):h.register(b,sb,v,sample(v))
            with self.assertRaises(BrokerError):h.register(b,sb,w[ids[8]].allowed_uuids[0],sample(v))
            now[0]+=6
            h.register(b,sb,v,sample(v));self.assertEqual(h.summary()["workers"][0]["physical_id"],"unassigned")
            h.register(a,str(uuid.uuid4()),u,sample(u));j=h.submit("research","matmul",P,"x");now[0]+=2
            lease=h.claim(b,sb,"x");self.assertEqual(lease["jobs"][0]["id"],j)
            now[0]+=6
            with self.assertRaises(BrokerError):h.register(a,str(uuid.uuid4()),v,sample(v))
            h.node_maintenance(w[a].node,True,"isolate node")
            with self.assertRaises(BrokerError):h.node_maintenance(w[a].node,False,"quarantine unresolved")
            self.assertEqual(sum(x["drained"] for x in h.summary()["workers"]),8)
        finally:h.close()
    def test_node_drain_resume(self):
        t,w=policies();h=Hub(":memory:",t,w)
        try:
            node=w[next(iter(w))].node;self.assertEqual(h.node_maintenance(node,True,"rack maintenance")["workers"],8)
            self.assertEqual(sum(v["drained"] for v in h.summary()["workers"]),8)
            self.assertEqual(h.node_maintenance(node,False,"complete")["workers"],8)
            self.assertEqual(sum(v["drained"] for v in h.summary()["workers"]),0)
        finally:h.close()
    def test_128_multi_replica_node_loss_and_retry(self):
        result=run_128()
        self.assertEqual(result["initial_unique_leases"],128)
        self.assertEqual(result["unique_physical_uuids"],128)
        self.assertEqual(result["accepted_jobs"],128)
        self.assertEqual(result["quarantined_slots"],8)
        self.assertEqual(result["fenced_old_receipts"],8)
        self.assertEqual(result["retried_jobs"],8)
def run_128():
    t,w=policies();clock=[1000.0];start=time.monotonic()
    nodes={n["node"]:n for n in config()["nodes"]}
    with tempfile.TemporaryDirectory() as d:
        path=os.path.join(d,"db");h=[Hub(path,t,w,clock=lambda:clock[0],shared_sqlite_test=True,retry_pure_matmul=1) for i in range(3)]
        try:
            keys=list(w);ses={k:str(uuid.uuid4()) for k in keys};gpu={}
            # Assign reversed physical device ordering to simulate arbitrary Kubernetes device allocation.
            for idx,k in enumerate(keys):
                p=w[k];u=p.allowed_uuids[7-(idx%8)];gpu[k]=u;node=nodes[p.node];h[idx%3].register(k,ses[k],u,sample(u,node["model_fixture"],node["total_mib_fixture"]))
            registered=time.monotonic()
            jobs=[h[i%3].submit("research" if i%2==0 else "inference","matmul",P,str(i)) for i in range(128)]
            clock[0]+=3
            def claim(idx,k):return h[idx%3].claim(k,ses[k],"initial")
            with concurrent.futures.ThreadPoolExecutor(32) as ex:
                futures=[ex.submit(claim,i,k) for i,k in enumerate(keys)]
                batches={k:f.result() for k,f in zip(keys,futures)}
            first=time.monotonic()
            leases=[b["lease"] for b in batches.values()];assert None not in leases and len(set(leases))==128
            assert {j["id"] for batch in batches.values() for j in batch["jobs"]}==set(jobs)
            assert sum(x["state"]=="busy" for x in h[0].summary()["workers"])==128
            # Eight slots on one physical host disappear while 120 stay alive.
            failed=keys[:8];healthy=keys[8:];clock[0]+=10
            for i,k in enumerate(healthy):h[i%3].heartbeat(k,ses[k],sample(gpu[k],nodes[w[k].node]["model_fixture"],nodes[w[k].node]["total_mib_fixture"]))
            clock[0]+=6
            for i,k in enumerate(healthy):finish(h[i%3],k,ses[k],batches[k])
            stale=0
            for k in failed:
                try:finish(h[1],k,ses[k],batches[k])
                except BrokerError:stale+=1
            # First Hub process lost; remaining two share state; replay pure matrix work only.
            h[0].close();h[0]=None
            for i,k in enumerate(healthy[:8]):
                b=h[1+i%2].claim(k,ses[k],"retry");assert b["jobs"];finish(h[1+i%2],k,ses[k],b)
            result=[h[1].get("research" if i%2==0 else "inference",jid) for i,jid in enumerate(jobs)]
            return dict(simulated_slots=128,simulated_nodes=16,initial_unique_leases=len(set(leases)),unique_physical_uuids=len(set(gpu.values())),accepted_jobs=sum(j["status"]=="succeeded" and j["result"]==[[6]] for j in result),quarantined_slots=sum(x["state"]=="quarantined" for x in h[1].summary()["workers"]),fenced_old_receipts=stale,retried_jobs=sum(j["attempts"]==2 for j in result),local_enrollment_s=round(registered-start,3),local_queue_and_dispatch_s=round(first-registered,3),local_total_s=round(time.monotonic()-start,3),scope="three SQLite hubs, synthetic GPU telemetry, CPU reference outcomes, no real GPU/PG/K8s")
        finally:
            for x in h:
                if x:x.close()
if __name__=="__main__":unittest.main()

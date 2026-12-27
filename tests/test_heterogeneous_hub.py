"""Independent Hub scheduling/ledger tests; no GPU or downloaded model."""
import threading,time,uuid,unittest,tempfile
from dataclasses import replace
from pathlib import Path
from broker import BrokerError
from hub import Hub,Policy,WorkerPolicy,session_digest
from inference import VLLMBackend
from software_slices import parse_layout,MIB

GPU="GPU-"+str(uuid.UUID(int=100))
P={"op":"generate","prompt":"hello","max_tokens":8}
def raw():
    return {"device_total_mib":8192,"reserve_mib":2048,
        "models":{"small":{"model_manifest_sha256":"a"*64,"kv_bytes_per_token":1024,"max_context":128,"tokenizer_subpath":"tok-small"},
                  "large":{"model_manifest_sha256":"b"*64,"kv_bytes_per_token":4096,"max_context":256,"tokenizer_subpath":"tok-large"}},
        "slices":[dict(id="a-small",tenant="a",profile="small",memory_mib=2048,model_mib=1000,kv_mib=256,workspace_mib=512,max_jobs=4,max_units=16),
                  dict(id="b-large",tenant="b",profile="large",memory_mib=2048,model_mib=1000,kv_mib=256,workspace_mib=512,max_jobs=4,max_units=16)]}
def policies():
    return {t:Policy(1 if t=="b" else 1000,1000,1024*MIB,1000000,(p,),software_slice_only=True) for t,p in (("a","small"),("b","large"))}
def estimators():
    return {p:VLLMBackend(p,"fixture",kv,ctx,tokenize=lambda x:list(x),transport=lambda _:{}).describe for p,kv,ctx in (("small",1024,128),("large",4096,256))}
def worker(batch=8,**kw):return WorkerPolicy("n",GPU,"small",512*MIB,batch,backend="vllm",engine_revision="fixture",software_slices=raw(),**kw)
def report(blocked=False,gpu=GPU):
    state=lambda b:{"state":"blocked" if b else "cold","generation":0,"last_error":"process_group_unconfirmed" if b else None}
    return dict(uuid=gpu,model="simulated",driver="synthetic",mig="Disabled",total_mib=8192,free_mib=7000,temperature_c=40,util_pct=0,
                software_slice_status={"a-small":state(False),"b-large":state(blocked)})
def finish(h,s,lease):
    return h.finish("w",s,lease["lease"],[{"id":j["id"],"status":"succeeded","result":{"text":j["model_profile"],"usage":{"prompt_tokens":5,"completion_tokens":2},"timing":{"wall_s":0.1,"ttft_s":0.01}}} for j in lease["jobs"]],.2)
class HeterogeneousHub(unittest.TestCase):
    def hub(self,batch=8,db=":memory:",clock=time.time):
        h=Hub(db,policies(),{"w":worker(batch)},estimators=estimators(),clock=clock,timeout=10)
        s=str(uuid.uuid4());h.register("w",s,GPU,report(),slice_layout_sha256=parse_layout(raw(),"vllm").digest)
        return h,s
    def test_model_owner_enrollment_no_fallback_and_contract(self):
        for wp,ts,ests in ((replace(worker(),profile="missing"),policies(),estimators()),
                           (worker(),{**policies(),"b":replace(policies()["b"],profiles=("small",))},estimators()),
                           (worker(),{**policies(),"b":replace(policies()["b"],profiles=("small","large"))},estimators()),
                           (worker(),policies(),{"small":estimators()["small"]}),
                           (worker(),policies(),{"small":estimators()["small"],"large":estimators()["small"]})):
            with self.assertRaises(ValueError):Hub(":memory:",ts,{"w":wp},estimators=ests)
        wrong=raw();wrong["models"]["large"]["model_manifest_sha256"]="c"*64
        alt=replace(worker(),physical_id="GPU-"+str(uuid.UUID(int=101)),software_slices=wrong)
        with self.assertRaisesRegex(ValueError,"contract differs"):Hub(":memory:",policies(),{"w":worker(),"alt":alt},estimators=estimators())
        h,s=self.hub();self.addCleanup(h.close)
        for t,p in (("a","large"),("b","small")):
            with self.assertRaises(BrokerError):h.submit(t,p,P,"wrong")
        with self.assertRaises(BrokerError):h.submit("a","small",{"op":"generate","prompt":"x"*180,"max_tokens":8},"context")
        with self.assertRaises(BrokerError):h.submit("b","large",{**P,"model_profile":"small"},"forged")
        h.submit("b","large",{"op":"generate","prompt":"x"*180,"max_tokens":8},"large-context")
        self.assertEqual(h.summary()["workers"][0]["profiles"],["large","small"])
    def test_bounded_per_slice_flood_lease_identity_and_per_model_metrics(self):
        now=[1000.0];h,s=self.hub(clock=lambda:now[0]);self.addCleanup(h.close)
        for i in range(600):h.submit("a","small",P,"flood"+str(i))
        b=h.submit("b","large",P,"beta")
        l=h.claim("w",s,"once");self.assertEqual(len(l["jobs"]),5)
        self.assertIn(b,[j["id"] for j in l["jobs"]])
        self.assertEqual({j["slice_id"]:j["model_profile"] for j in l["jobs"]},{"a-small":"small","b-large":"large"})
        self.assertTrue(all(j["slice_layout_sha256"]==parse_layout(raw(),"vllm").digest for j in l["jobs"]))
        self.assertEqual(h.claim("w",s,"once"),l)
        self.assertEqual(h.db.execute("SELECT COUNT(*) FROM vt WHERE profile IN ('small','large')").fetchone()[0],2)
        self.assertEqual(h.db.execute("SELECT COUNT(*) FROM hub_meta").fetchone()[0],2,"preserve PostgreSQL DR metadata contract")
        self.assertEqual(h.db.execute("SELECT COUNT(*) FROM batch_perf_context").fetchone()[0],0)
        now[0]+=.5;before=h.epochs.copy();finish(h,s,l)
        self.assertEqual(h.epochs,{k:v+1 for k,v in before.items()})
        self.assertEqual(h.get("b",b)["result"]["text"],"large")
        self.assertEqual({x["profile"]:x["requests"] for x in h.llm_metrics()},{"small":4,"large":1})
        self.assertFalse(h.get("a",b));self.assertFalse(h.performance())
    def test_durable_rotation_with_global_batch_one(self):
        now=[1000.]
        with tempfile.TemporaryDirectory() as d:
            db=str(Path(d)/"queue.db")
            h,s=self.hub(1,db,clock=lambda:now[0])
            try:
                for t,p in (("a","small"),("b","large")):
                    for i in range(5):h.submit(t,p,P,str(i))
                l=h.claim("w",s,"first");self.assertEqual(l["jobs"][0]["model_profile"],"small")
                now[0]+=.5;finish(h,s,l)
            finally:h.close()
            h=Hub(db,policies(),{"w":worker(1)},estimators=estimators(),clock=lambda:now[0],timeout=10)
            try:
                l=h.claim("w",s,"second");self.assertEqual(l["jobs"][0]["model_profile"],"large")
                now[0]+=.5;finish(h,s,l)
                self.assertEqual(h.claim("w",s,"third")["jobs"][0]["model_profile"],"small")
            finally:h.close()
    def test_blocked_secondary_and_fence_whole_lease(self):
        now=[1000.0];h,s=self.hub(clock=lambda:now[0]);self.addCleanup(h.close)
        a=h.submit("a","small",P,"alpha");b=h.submit("b","large",P,"beta")
        h.heartbeat("w",s,report(True))
        l=h.claim("w",s,"a");self.assertEqual([j["id"] for j in l["jobs"]],[a])
        now[0]+=.5;finish(h,s,l)
        self.assertFalse(h.claim("w",s,"blocked")["jobs"])
        h.heartbeat("w",s,report())
        a2=h.submit("a","small",P,"alpha2");l=h.claim("w",s,"both")
        self.assertEqual({j["id"] for j in l["jobs"]},{a2,b})
        now[0]+=11
        with self.assertRaises(BrokerError):finish(h,s,l)
        self.assertEqual(h.get("a",a2)["status"],"lost");self.assertEqual(h.get("b",b)["status"],"lost")
    def test_secondary_profile_wakes_waiting_worker(self):
        h,s=self.hub();self.addCleanup(h.close)
        start=threading.Event();result={}
        real=h.claim
        def claim(*args):
            r=real(*args)
            start.set()
            return r
        h.claim=claim
        th=threading.Thread(target=lambda:result.update(h.claim_wait("w",s,"wait",5)))
        th.start();self.assertTrue(start.wait(1))
        b=h.submit("b","large",P,"wake")
        th.join(.8)
        if th.is_alive():th.join(6);self.fail("secondary profile did not wake before periodic polling")
        self.assertEqual(result["jobs"][0]["id"],b)
    def test_plain_worker_cannot_substitute_for_sliced_rollout(self):
        p=replace(worker(),physical_id="GPU-"+str(uuid.UUID(int=101)),software_slices=None)
        h=Hub(":memory:",policies(),{"w":worker(),"plain":p},estimators=estimators());self.addCleanup(h.close)
        s=str(uuid.uuid4());h.register("w",s,GPU,report(),slice_layout_sha256=parse_layout(raw(),"vllm").digest)
        h.register("plain",str(uuid.uuid4()),p.physical_id,report(gpu=p.physical_id))
        with self.assertRaisesRegex(BrokerError,"insufficient"):h.rollout_begin("w",str(uuid.uuid4()),session_digest(s),1,"must preserve capacity")
if __name__=="__main__":unittest.main()

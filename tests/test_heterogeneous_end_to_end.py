"""Combined real HTTP control plane and actual two fixture engine subprocesses."""
import hashlib,json,subprocess,sys,tempfile,threading,time,unittest,urllib.request,urllib.error,uuid
from pathlib import Path
from hub import Hub,Policy,WorkerPolicy
from gateway import create_server
from worker import Client,Worker
from software_slices import MIB
from vllm_slice_executor import ModelSlices
from test_hetero_config import layout
from model_slice_acceptance import qualify

GPU="GPU-"+str(uuid.UUID(int=21))

class Combined(unittest.TestCase):
    def test_two_model_tokenizers_profile_ownership_independent_recovery(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup);root=Path(tmp.name)
        configs={}
        for profile in ("model-a","model-b"):
            model=root/profile;model.mkdir()
            tok=model/"tok" if profile=="model-a" else model
            tok.mkdir(exist_ok=True);configs[profile]=dict(model=model,manifest=root/(profile+".json"),tokenizer=tok)
        def launcher(s,path):
            return subprocess.Popen([sys.executable,str(Path(__file__).with_name("model_slice_fixture.py")),str(path),"gf-"+s.id],start_new_session=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        l=layout()
        backend=ModelSlices(l,GPU,profile_configs=configs,fixture_launcher=launcher,
                            fixture_tokenize={"model-a":lambda t:[ord(c) for c in t],"model-b":lambda t:[ord(c) for c in t for _ in range(2)]},
                            start_timeout=5,lease_timeout=15,idle_seconds=1)
        self.addCleanup(backend.close)
        tenants={k:Policy(1,100,64*MIB,10000,(profile,),software_slice_only=True) for k,profile in (("alpha","model-a"),("beta","model-b"))}
        h=Hub(str(root/"ledger.db"),tenants,{"parent":WorkerPolicy("node",GPU,"model-a",64*MIB,8,backend="vllm",software_slices=l)},estimators=backend.describers)
        self.addCleanup(h.close)
        tokens={k:"fixture-token-unique-"+k for k in ("alpha","beta","parent","admin")}
        creds={hashlib.sha256(v.encode()).digest():("worker" if k=="parent" else "admin" if k=="admin" else "tenant",k) for k,v in tokens.items()}
        server=create_server(h,creds,"127.0.0.1",0);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        self.addCleanup(server.server_close);self.addCleanup(thread.join);self.addCleanup(server.shutdown)
        url=f"http://127.0.0.1:{server.server_port}"
        w=Worker(Client(url,tokens["parent"]),backend,GPU)
        w.report=lambda:dict(uuid=GPU,model="synthetic fixture",driver="fixture",mig="Disabled",total_mib=10240,free_mib=10240,temperature_c=40,util_pct=0,software_slice_status=backend.lifecycle())
        w.register()
        def call(k,path,data=None,idem=None):
            headers={"Authorization":"Bearer "+tokens[k]}
            if data is not None:headers.update({"Content-Type":"application/json","Idempotency-Key":idem})
            req=urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers=headers)
            with urllib.request.urlopen(req,timeout=8) as r:return json.load(r)
        def submit(k,profile,idem,text="hello"):
            return call(k,"/v1/jobs",{"profile":profile,"payload":{"op":"generate","prompt":text,"max_tokens":16}},idem)["id"]
        def get(k,j):return call(k,"/v1/jobs/"+j)
        # The independently prepared acceptance gate consumes the actual
        # Hub HTTP summary, with clearly synthetic fixture inventory.
        summary=call("admin","/admin/summary")
        plan={"parents":[{"worker":"parent","gpu_uuid":GPU,"profile":"model-a","slice_count":2,"layout_sha256":backend.layout.digest,
                           "tenant_token_envs":{"alpha":"GF_ACCEPT_ALPHA","beta":"GF_ACCEPT_BETA"}}]}
        fixture_inventory={"source":"synthetic_fixture","nodes":[{"node":"node","observed_at":time.time(),"gpus":[w.report()]}]}
        verified=qualify(plan,fixture_inventory,summary)
        self.assertEqual(verified["scope"],"SYNTHETIC_FIXTURE")
        self.assertFalse(verified["physical_gpu_attested"])
        a=submit("alpha","model-a","a");b=submit("beta","model-b","b")
        self.assertTrue(w.step());ea,eb=backend.instances["alpha-slice"],backend.instances["beta-slice"]
        self.assertNotEqual(ea.proc.pid,eb.proc.pid)
        self.assertEqual(get("alpha",a)["result"]["usage"]["prompt_tokens"],5)
        self.assertEqual(get("beta",b)["result"]["usage"]["prompt_tokens"],10)
        self.assertEqual(get("alpha",a)["result"]["text"],"gf-alpha-slice fixture result")
        self.assertEqual(get("beta",b)["result"]["text"],"gf-beta-slice fixture result")
        self.assertEqual(submit("alpha","model-a","a"),a)
        with self.assertRaises(urllib.error.HTTPError) as e:get("beta",a)
        self.assertEqual(e.exception.code,404);e.exception.close()
        with self.assertRaises(urllib.error.HTTPError) as e:submit("alpha","model-b","wrong-model")
        self.assertIn(e.exception.code,(400,403,404));e.exception.close()
        a2=submit("alpha","model-a","fault","CRASH_FIXTURE");b2=submit("beta","model-b","healthy")
        self.assertTrue(w.step());self.assertEqual(get("alpha",a2)["status"],"failed")
        self.assertEqual(get("beta",b2)["status"],"succeeded");beta_pid=eb.proc.pid
        a3=submit("alpha","model-a","recovery");self.assertTrue(w.step());self.assertEqual(get("alpha",a3)["status"],"succeeded")
        self.assertEqual(ea.generation,2);self.assertEqual(eb.proc.pid,beta_pid)
        # Idle reclamation keeps static model, ownership and budget.
        ea.last_used=eb.last_used=time.monotonic()-2
        backend.cache_report();backend.cache_report()
        self.assertTrue(all(i.proc is None for i in backend.instances.values()))
        b3=submit("beta","model-b","reclaim");self.assertTrue(w.step());self.assertEqual(get("beta",b3)["status"],"succeeded")
        self.assertEqual(eb.generation,2);self.assertEqual(ea.state,"cold")
        self.assertEqual(backend.layout.digest, w.backend.layout_digest)

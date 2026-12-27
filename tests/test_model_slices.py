"""Actual isolated fixture processes + private loopback HTTP and Hub HTTP, no GPU/model."""
import hashlib,json,subprocess,sys,tempfile,threading,unittest,urllib.request,urllib.error,uuid,time
from pathlib import Path
from dataclasses import replace
from unittest.mock import patch
from software_slices import parse_layout,MIB
from vllm_slice_executor import ModelSlices,engine_args
from hub import Hub,Policy,WorkerPolicy,policy_dict
from broker import BrokerError
from worker import Worker,Client
from gateway import create_server
from telemetry import validate

def layout():
    return {"device_total_mib":8192,"reserve_mib":2048,"model_manifest_sha256":"a"*64,
            "kv_bytes_per_token":65536,"max_context":256,"tokenizer_subpath":"tok",
            "slices":[{"id":"alpha-model","tenant":"alpha","memory_mib":2048,"model_mib":1000,"kv_mib":256,"workspace_mib":512,"max_jobs":2,"max_units":16},
                      {"id":"beta-model","tenant":"beta","memory_mib":2048,"model_mib":1000,"kv_mib":256,"workspace_mib":512,"max_jobs":2,"max_units":16}]}
GPU="GPU-"+str(uuid.UUID(int=10))
GEN={"op":"generate","prompt":"hello","max_tokens":16}

class ModelSliceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.model=self.root/"model";self.model.mkdir();(self.model/"tok").mkdir()
        def launcher(s,path):
            return subprocess.Popen([sys.executable,str(Path(__file__).with_name("model_slice_fixture.py")),str(path),"gf-"+s.id],start_new_session=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        self.backend=ModelSlices(layout(),GPU,self.model,self.root/"manifest.json",self.model/"tok",
                                 start_timeout=5,lease_timeout=15,idle_seconds=1,
                                 fixture_launcher=launcher,fixture_tokenize=lambda x:[ord(c) for c in x])
        self.addCleanup(self.backend.close)
    def gpu_report(self):
        return dict(uuid=GPU,model="synthetic fixture",driver="fixture",mig="Disabled",total_mib=8192,free_mib=8192,temperature_c=40,util_pct=0,software_slice_status=self.backend.lifecycle())

    def test_budget_manifest_and_offload_flags(self):
        l=parse_layout(layout(),"vllm")
        self.assertEqual(l.by_tenant("alpha").request_bytes,256*MIB*4//5)
        for field in ("model_mib","kv_mib","workspace_mib"):
            bad=layout();bad["slices"][0][field]=3000
            with self.assertRaises(ValueError):parse_layout(bad,"vllm")
        bad=layout();bad["tokenizer_subpath"]="../outside"
        with self.assertRaises(ValueError):parse_layout(bad,"vllm")
        bad=layout();bad["model_manifest_sha256"]="not-reviewed"
        with self.assertRaises(ValueError):parse_layout(bad,"vllm")
        args=engine_args(self.model,self.model/"tok",l,l.slices[0],"/tmp/test.sock")
        self.assertIn("--kv-cache-memory-bytes",args);self.assertIn("--uds",args)
        self.assertNotIn("--gpu-memory-utilization",args)
        self.assertIn("--disable-prefix-caching",args);self.assertIn("--disable-extensible-kv-cache",args)
        self.assertNotIn("--trust-remote-code",args)
        self.assertNotIn("--cpu-offload-gb",args)

    def test_actual_private_engine_lifecycle_failure_and_reclaim(self):
        tenants={k:Policy(1,100,2048*MIB,100000,("llm",),software_slice_only=True) for k in ("alpha","beta")}
        wp=WorkerPolicy("node",GPU,"llm",512*MIB,8,backend="vllm",software_slices=layout())
        h=Hub(":memory:",tenants,{"parent":wp},estimators={"llm":self.backend.est.describe});self.addCleanup(h.close)
        tokens={k:"fixture-exclusive-key-"+k for k in ("alpha","beta","parent","admin")}
        principals={hashlib.sha256(v.encode()).digest():("worker" if k=="parent" else "admin" if k=="admin" else "tenant",k) for k,v in tokens.items()}
        srv=create_server(h,principals,"127.0.0.1",0);th=threading.Thread(target=srv.serve_forever,daemon=True);th.start()
        self.addCleanup(srv.server_close);self.addCleanup(th.join);self.addCleanup(srv.shutdown)
        url=f"http://127.0.0.1:{srv.server_port}"
        def call(k,path,data=None,idem=None):
            headers={"Authorization":"Bearer "+tokens[k]}
            if data is not None:headers.update({"Content-Type":"application/json","Idempotency-Key":idem})
            with urllib.request.urlopen(urllib.request.Request(url+path,data=json.dumps(data).encode() if data is not None else None,headers=headers),timeout=8) as r:return json.load(r)
        def submit(k,idem,payload=GEN):return call(k,"/v1/jobs",{"profile":"llm","payload":payload},idem)["id"]
        def get(k,j):return call(k,"/v1/jobs/"+j)
        w=Worker(Client(url,tokens["parent"]),self.backend,GPU);w.report=self.gpu_report;w.register()
        self.assertTrue(all(x["state"]=="cold" for x in self.backend.lifecycle().values()))
        a,b=submit("alpha","a"),submit("beta","a");self.assertTrue(w.step())
        self.assertEqual(get("alpha",a)["result"]["text"],"gf-alpha-model fixture result")
        self.assertEqual(get("beta",b)["result"]["text"],"gf-beta-model fixture result")
        self.assertNotEqual(self.backend.instances["alpha-model"].proc.pid,self.backend.instances["beta-model"].proc.pid)
        self.assertEqual(submit("alpha","a"),a)
        with self.assertRaises(urllib.error.HTTPError) as e:get("beta",a)
        self.assertEqual(e.exception.code,404);e.exception.close()
        w.call("heartbeat",{"telemetry":w.report(),"kv_cache":None})
        row=h.summary()["workers"][0];self.assertEqual(row["telemetry"]["software_slice_status"]["alpha-model"]["state"],"ready")
        alpha=submit("alpha","fault",{**GEN,"prompt":"CRASH_FIXTURE"});beta=submit("beta","healthy")
        self.assertTrue(w.step())
        self.assertEqual(get("alpha",alpha)["status"],"failed")
        self.assertEqual(get("beta",beta)["result"]["text"],"gf-beta-model fixture result")
        failed=self.backend.lifecycle();self.assertEqual(failed["alpha-model"]["state"],"failed");self.assertEqual(failed["beta-model"]["generation"],1)
        a2=submit("alpha","recovery");self.assertTrue(w.step());self.assertEqual(get("alpha",a2)["status"],"succeeded")
        self.assertEqual(self.backend.lifecycle()["alpha-model"]["generation"],2)
        # Reclaim warm idle engines; use a fixture clock-age adjustment rather
        # than wall sleeping. No active lock can be stopped.
        for i in self.backend.instances.values():i.last_used=time.monotonic()-2
        self.backend.cache_report();self.backend.cache_report()
        self.assertTrue(all(i.proc is None and i.state=="cold" for i in self.backend.instances.values()))
        b2=submit("beta","reclaim");self.assertTrue(w.step())
        self.assertEqual(get("beta",b2)["status"],"succeeded")
        self.assertEqual(self.backend.lifecycle()["beta-model"]["generation"],2)
        with self.assertRaises(BrokerError):h.submit("alpha","llm",{**GEN,"stream":True},"stream")
        # Failure of telemetry cannot be silently treated as ready capacity.
        # A blocked slice remains queued and never crowds its healthy peer.
        blocked=self.gpu_report();blocked["software_slice_status"]["alpha-model"]["state"]="blocked"
        h.heartbeat("parent",w.session,blocked)
        pending=submit("alpha","blocked");healthy=submit("beta","still-healthy")
        self.assertTrue(w.step());self.assertEqual(get("alpha",pending)["status"],"queued");self.assertEqual(get("beta",healthy)["status"],"succeeded")
        missing=self.gpu_report();missing.pop("software_slice_status");h.heartbeat("parent",w.session,missing)
        self.assertEqual(h.summary()["workers"][0]["capacity_bytes"],0)

    def test_layout_binding_and_model_manifest_fail_closed(self):
        tenants={k:Policy(1,100,2048*MIB,100000,("llm",),software_slice_only=True) for k in ("alpha","beta")}
        wp=WorkerPolicy("node",GPU,"llm",512*MIB,8,backend="vllm",software_slices=layout())
        h=Hub(":memory:",tenants,{"parent":wp},estimators={"llm":self.backend.est.describe});self.addCleanup(h.close)
        s=str(uuid.uuid4())
        with self.assertRaisesRegex(BrokerError,"attestation"):h.register("parent",s,GPU,self.gpu_report(),slice_layout_sha256="b"*64)
        bad=self.gpu_report();bad.pop("software_slice_status")
        with self.assertRaisesRegex(BrokerError,"lifecycle"):h.register("parent",s,GPU,bad,slice_layout_sha256=self.backend.layout_digest)
        with self.assertRaises(ValueError):Hub(":memory:",tenants,{"parent":replace(wp,kv_capacity_bytes=100,max_kv_utilization=.8)},estimators={"llm":self.backend.est.describe})

    def test_unconfirmed_group_blocks_restart_without_signalling_stale_pid(self):
        from unittest.mock import Mock
        instance=self.backend.instances["alpha-model"]
        proc=Mock();proc.pid=123456;proc.poll.return_value=0;instance.proc=proc
        with patch("vllm_slice_executor.os.killpg",return_value=None) as signal_group,patch("vllm_slice_executor.time.sleep"):
            # Fixture of a leader that exited but whose group still exists.
            instance._stop()
        self.assertTrue(instance.blocked);self.assertEqual(instance.state,"blocked")
        self.assertTrue(all(c.args==(123456,0) for c in signal_group.call_args_list))
        with self.assertRaisesRegex(RuntimeError,"cleanup unconfirmed"):instance.ensure(time.monotonic()+1)

    def test_image_entrypoint_uses_reviewed_slice_parent(self):
        from gpu_worker_entry import command
        args=["--hub","https://hub.invalid","--token-env","WORKER_TOKEN","--model","/models/model","--tokenizer-path","/models/model/tok","--kv-bytes","65536","--max-context","256","--model-manifest","/models/manifest.json","--expected-manifest-sha256","a"*64]
        normal=command({"profile":"vllm"},args)
        self.assertTrue(normal[1].endswith("supervise_vllm.py"))
        sliced=command({"profile":"vllm"},args+["--slice-layout","/slice/layout.json","--slice-idle-seconds","30"])
        self.assertTrue(sliced[1].endswith("worker.py"));self.assertIn("vllm",sliced)
        with self.assertRaises(ValueError):command({"profile":"vllm"},args+["--slice-layout","relative"])

    def test_static_helm_private_layout_and_model_artifact_mount(self):
        from deploy.helm_values import render
        c={"admin_token_env":"ADMIN_TOKEN","tenants":{k:{"token_env":k.upper()+"_TOKEN","weight":1,"max_pending":100,"max_bytes":8*MIB,"daily_units":10000,"profiles":["llm"],"software_slice_only":True} for k in ("alpha","beta")},
           "workers":{"parent":{"token_env":"WORKER_TOKEN","node":"node","physical_id":GPU,"profile":"llm","backend":"vllm","batch_size":8,"batch_bytes":512*MIB,"software_slices":layout()}},
           "inference_profiles":{"llm":{"model":"/models/model","tokenizer_path":"/models/model/tok","model_mount_path":"/models","model_claim":"approved-model","kv_bytes_per_token":65536,"max_context":256,"model_manifest_path":"/models/manifest.json","model_manifest_sha256":"a"*64}},
           "transport_security":{"tls_secret":"gf-tls","worker_ca_secret":"gf-ca","hub_credentials_secret":"gf-creds"}}
        r=render(c,"gf-test","local/hub:dev","existing-token","local/vllm:dev")
        pod=next(o for o in r["objects"] if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-parent")["spec"]["template"]["spec"]
        w=pod["containers"][0];self.assertTrue(w["command"][-1].endswith("worker.py"))
        self.assertIn("--slice-layout",w["args"]);self.assertIn("--model-manifest",w["args"])
        self.assertEqual(w["resources"]["limits"]["nvidia.com/gpu"],1)
        self.assertTrue(next(x for x in w["volumeMounts"] if x["name"]=="slice-layout")["readOnly"])
        self.assertTrue(any(x["mountPath"]=="/models" and x["readOnly"] for x in w["volumeMounts"]))
        c["inference_profiles"]["llm"]["model_manifest_path"]="/models/model/manifest.json"
        with self.assertRaisesRegex(ValueError,"reviewed manifest"):render(c,"gf-test","local/hub:dev","existing-token","local/vllm:dev")

    def test_kv_budget_not_total_model_memory_and_no_fallback(self):
        raw=layout();raw["slices"][0]["kv_mib"]=1
        tenants={k:Policy(1,100,2048*MIB,100000,("llm",),software_slice_only=True) for k in ("alpha","beta")}
        wp=WorkerPolicy("node",GPU,"llm",512*MIB,8,backend="vllm",software_slices=raw)
        h=Hub(":memory:",tenants,{"parent":wp},estimators={"llm":self.backend.est.describe});self.addCleanup(h.close)
        with self.assertRaises(BrokerError):h.submit("alpha","llm",GEN,"would-use-model-reserve")
        self.assertTrue(h.submit("alpha","llm",{"op":"generate","prompt":"x","max_tokens":1},"fits-kv"))
        self.assertTrue(h.submit("beta","llm",GEN,"wider-kv"))

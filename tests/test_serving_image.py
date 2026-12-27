"""Dedicated serving context, artifact, GPU metadata and private TLS CPU fixture."""
import datetime as dt,hashlib,http.client,json,os,shutil,ssl,subprocess,sys,tempfile,threading,unittest
from pathlib import Path
from serving_image import (validate_runtime,prepare,verify_context,check_build,artifact_contract,
    parse_gpu,engine_command,assert_flags,proxy_server,secret_text,verify_scan_evidence,canon,sha)
from model_install import ModelStore
from model_manifest import create,digest
from test_model_install import fixture
from test_serving_engines import Fixture
from serving_engines import ServingRouter

ROOT=Path(__file__).resolve().parents[1]
def spec(engine="vllm",mode="generate"):
    return {"schema":"gf-dedicated-serving-runtime-v1","engine":engine,"base_image":"reviewed.example/engine@sha256:"+"a"*64,
            "python":f"{sys.version_info.major}.{sys.version_info.minor}","cuda":"12.6","minimum_driver":"560.35.03",
            "compute_capabilities":["8.0","8.9"],"packages":{engine:"fixture-version","torch":"2.0.0+cu126","transformers":"4.0.0"} if engine!="llama_cpp" else {},
            "engine_binary":"/opt/llama-server" if engine=="llama_cpp" else None,"engine_binary_sha256":"b"*64 if engine=="llama_cpp" else None,
            "engine_revision":"fixture-reviewed-revision","review_reference":"synthetic scope only","mode":mode}
class ServingImage(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):
        for base,dirs,files in os.walk(self.root):
            os.chmod(base,0o700)
        self.tmp.cleanup()
    def runtime(self,engine="vllm"):
        s=spec(engine);p=self.root/(engine+".json");p.write_bytes(canon(s));return s,p
    def test_actual_cli_prepare_verify_and_tamper(self):
        for engine in ("vllm","sglang","llama_cpp"):
            s,p=self.runtime(engine);out=self.root/(engine+"-context")
            def cli(*args):
                return subprocess.run([sys.executable,str(ROOT/"serving_image.py"),*args],capture_output=True,text=True)
            r=cli("prepare","--runtime-spec",str(p),"--output",str(out))
            self.assertEqual(r.returncode,0,r.stdout+r.stderr);self.assertFalse(json.loads(r.stdout)["image_built"])
            self.assertEqual(cli("verify-context","--context",str(out)).returncode,0)
            self.assertEqual(verify_context(out)["runtime"],s)
            self.assertFalse((out/"weights").exists())
            (out/"app"/"serving_image.py").write_text("unreviewed")
            self.assertEqual(cli("verify-context","--context",str(out)).returncode,2)
    def test_no_model_build_metadata_and_gpu_contract(self):
        s=spec();r=check_build(s,get_version=lambda x:s["packages"][x],python=s["python"],machine="x86_64",system="Linux")
        self.assertFalse(r["gpu_validated"])
        with self.assertRaises(ValueError):check_build(s,get_version=lambda x:"bad",python=s["python"],machine="x86_64",system="Linux")
        line="GPU-11111111-1111-1111-1111-111111111111, NVIDIA fixture, 560.35.03, 81920, Disabled, 8.0"
        self.assertEqual(parse_gpu(line,s)["compute_capability"],"8.0")
        for bad in (line+"\n"+line,line.replace("Disabled","Enabled"),line.replace("560.35.03","525.60.13"),line.replace("8.0","7.0")):
            with self.assertRaises(ValueError):parse_gpu(bad,s)
        with self.assertRaises(ValueError):validate_runtime(dict(s,base_image="mutable:latest"))
        with self.assertRaises(ValueError):validate_runtime(dict(s,minimum_driver="510.0"))
    def test_reviewed_safetensors_artifact_identity_and_gguf_workflow(self):
        stage=self.root/"staged";store=self.root/"store";stage.mkdir();store.mkdir()
        fixture(stage/"one",profile="reviewed")
        mgr=ModelStore(stage,store);plan=mgr.plan({"stage_id":"one"});rec=mgr.install({"stage_id":"one"},plan["plan_sha256"])
        art=store/rec["artifact_id"]
        args=(art,"vllm",rec["manifest_sha256"],rec["review_sha256"],"reviewed",4096,".",1024)
        result=artifact_contract(*args);self.assertEqual(result["model"],str(art/"model"))
        with self.assertRaises(ValueError):artifact_contract(*args[:3],"0"*64,*args[4:])
        with self.assertRaises(ValueError):artifact_contract(args[0],"llama_cpp",*args[2:])
        # Synthetic GGUF header/bytes, no model decode, not a real GGUF model.
        p=store/"gguf-temp";m=p/"model";m.mkdir(parents=True);(m/"model.gguf").write_bytes(b"GGUF\x03\x00\x00\x00"+b"\0"*64)
        lic=b"Fixture license text only. No actual model license or claim."
        (m/"LICENSE").write_bytes(lic)
        review=dict(rec["review"]);review["license"]=dict(review["license"],sha256=sha(lic));(p/"review.json").write_bytes(canon(review))
        mh=create(m,p/"manifest.json");rh=sha(canon(review));aid=sha(canon({"manifest_sha256":mh,"review_sha256":rh}))
        for base,dirs,files in os.walk(p,topdown=False):
            for n in files:os.chmod(Path(base)/n,0o444)
            os.chmod(base,0o555)
        target=store/aid;p.rename(target)
        self.assertEqual(artifact_contract(target,"llama_cpp",mh,rh,"reviewed",4096,".",1024)["model"],str(target/"model"/"model.gguf"))
    def test_exact_engine_args_and_runtime_flag_gate(self):
        for engine in ("vllm","sglang","llama_cpp"):
            cmd=engine_command(spec(engine),{"model":"/models/review/model","tokenizer":"/models/review/tokenizer"},"reviewed",4096)
            self.assertIn("127.0.0.1",cmd);self.assertNotIn("--trust-remote-code",cmd)
            self.assertNotIn("--model-url",cmd);self.assertNotIn("--api-key",cmd)
            flags=" ".join(x for x in cmd if x.startswith("--"))
            class Result:stdout=flags;stderr=""
            assert_flags(cmd,{},run=lambda *a,**k:Result())
            class Missing:stdout="--model";stderr=""
            with self.assertRaises(ValueError):assert_flags(cmd,{},run=lambda *a,**k:Missing())
        self.assertIn("all",engine_command(spec("llama_cpp"),{"model":"/model.gguf","tokenizer":"."},"m",4096))
    @unittest.skipUnless(shutil.which("openssl"),"local TLS test requires openssl")
    def test_actual_private_https_proxy_token_and_sse(self):
        fixture_engine=Fixture("reviewed");self.addCleanup(fixture_engine.close)
        cert=self.root/"tls.crt";key=self.root/"tls.key"
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-keyout",str(key),"-out",str(cert),"-days","1","-subj","/CN=localhost","-addext","subjectAltName=DNS:localhost"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        token="fixture-token-value-123456789";(self.root/"token").write_text(token);(self.root/"token").chmod(0o400)
        self.assertEqual(secret_text(self.root/"token"),token)
        srv=proxy_server(("127.0.0.1",0),fixture_engine.server.server_port,"reviewed","generate",token,str(cert),str(key))
        th=threading.Thread(target=srv.serve_forever);th.start()
        try:
            def req(path,method="GET",body=None,auth=True):
                c=http.client.HTTPSConnection("localhost",srv.server_port,context=ssl.create_default_context(cafile=str(cert)),timeout=5)
                try:
                    headers={"Authorization":"Bearer "+token} if auth else {}
                    if body is not None:headers["Content-Type"]="application/json"
                    c.request(method,path,body=None if body is None else json.dumps(body),headers=headers)
                    r=c.getresponse();return r.status,r.read()
                finally:c.close()
            self.assertEqual(req("/health",auth=False)[0],200)
            self.assertEqual(req("/v1/models",auth=False)[0],401)
            self.assertEqual(req("/admin")[0],404)
            self.assertEqual(req("/v1/chat/completions","POST",{"model":"reviewed","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://evil.invalid/x"}}]}]})[0],400)
            self.assertEqual(fixture_engine.posts,[])
            cfg={"replicas":{"one":{"engine":"vllm","endpoint":f"https://localhost:{srv.server_port}","connect_ip":"127.0.0.1","ca_file":str(cert),"token_env":"TOKEN","model":"reviewed","upstream_model":"reviewed","capabilities":["chat"],"max_context":4096,"max_inflight":2}}}
            router=ServingRouter(cfg,env={"TOKEN":token});r={"model":"reviewed","operation":"chat","input":[{"role":"user","content":"test"}],"max_tokens":16,"stream":False}
            self.assertEqual(router.execute("tenant",r)["text"],"fixture")
            chunks=[];self.assertEqual(router.execute("tenant",dict(r,stream=True),chunks.append)["text"],"hello");self.assertEqual(chunks,["hello"])
            self.assertTrue(all(post[2] is None for post in fixture_engine.posts))  # token never forwarded
        finally:srv.shutdown();srv.server_close();th.join()
    def test_full_scan_evidence_separate_from_gpu_validation(self):
        s,p=self.runtime();ctx=self.root/"context";prepare(p,ctx)
        iid="sha256:"+"d"*64;native={"source":{"type":"image","metadata":{"imageID":iid}},"descriptor":{"name":"syft","version":"1.58.0"},"artifacts":[{"name":k,"version":v,"type":"python"} for k,v in s["packages"].items()]+[{"name":"libc","version":"1","type":"deb"}]}
        cdx={"bomFormat":"CycloneDX","components":[{"name":"fixture"}]};g={"descriptor":{"name":"grype","version":"0.124.0"},"matches":[]}
        db={"valid":True,"built":dt.datetime.now(dt.timezone.utc).isoformat()}
        inspect=[{"Id":iid,"Os":"linux","Architecture":"amd64","Config":{"User":"1000:1000","Entrypoint":["python3","/app/serving_image.py","run"],"Labels":{"gpu-fabric.context-sha256":digest(ctx/"build-manifest.json")}}}]
        paths=[]
        for name,obj in (("inspect",inspect),("syft",native),("cdx",cdx),("grype",g),("db",db)):
            f=self.root/(name+".json");f.write_text(json.dumps(obj));paths.append(f)
        out=verify_scan_evidence(ctx,*paths);self.assertTrue(out["engineering_scan_passed"]);self.assertFalse(out["runtime_validated"])
        g["matches"]=[{"vulnerability":{"severity":"High"}}];paths[3].write_text(json.dumps(g));self.assertFalse(verify_scan_evidence(ctx,*paths)["engineering_scan_passed"])
if __name__=="__main__":unittest.main()

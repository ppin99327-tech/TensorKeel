import unittest, tempfile, subprocess, time, hashlib, json, uuid, shutil, os
from pathlib import Path
from compliance import Compliance, sha, PRODUCT, COMMERCIAL_SCHEMA
from release_gate import gate,check_bom
from model_manifest import create,verify
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError
from deploy.ha import ha_pool
A="GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
IMG="fixture.invalid/hub@sha256:"+"a"*64
WORKER="fixture.invalid/worker@sha256:"+"b"*64
P={"op":"matmul","a":[[2]],"b":[[3]]}
def report(model="NVIDIA A100 TEST FIXTURE",driver="fixture-driver"):
    return dict(uuid=A,model=model,driver=driver,mig="Disabled",total_mib=40960,free_mib=38000,temperature_c=50,util_pct=2)
def bom(image,lic="MIT"):
    return {"bomFormat":"CycloneDX","specVersion":"1.5","metadata":{"component":{"type":"container","name":"test-only"},"properties":[{"name":"gpu-fabric:scope","value":"full-oci-image"},{"name":"gpu-fabric:image-ref","value":image}]},"components":[{"name":"test-package","version":"1","licenses":[{"license":{"id":lic}}]}]}
@unittest.skipUnless(shutil.which("openssl"),"openssl unavailable")
class SignedReview(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.d=Path(self.temp.name);d=self.d;self.now=time.time()
        self.key=d/"key.pem";self.pub=d/"pub.pem";self.m=d/"manifest.json";self.sig=d/"sig";self.hb=d/"hub.json";self.wb=d/"worker.json"
        subprocess.run(["openssl","genpkey","-algorithm","RSA","-pkeyopt","rsa_keygen_bits:2048","-out",str(self.key)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        subprocess.run(["openssl","pkey","-in",str(self.key),"-pubout","-out",str(self.pub)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        self.hb.write_text(json.dumps(bom(IMG)));self.wb.write_text(json.dumps(bom(WORKER)))
        e={"reference":"TEST-ONLY-FIXTURE-approval","expires_at":self.now+100}
        self.record={"schema":COMMERCIAL_SCHEMA,"template_only":False,"product":PRODUCT,"review_id":"SYNTHETIC TEST ONLY","reviewer":"TEST FIXTURE","markets":["JP"],"market_fto_reviews":{"JP":{**e,"reviewer":"TEST FIXTURE","reviewed_at":self.now-1,"decision":"approved"}},"expires_at":self.now+100,"distribution_review":e,"hub_image":IMG,"worker_image":WORKER,"hub_sbom_sha256":sha(self.hb.read_bytes()),"worker_sbom_sha256":sha(self.wb.read_bytes()),"devices":{A:{**e,"model":"NVIDIA A100 TEST FIXTURE","driver":"fixture-driver","deployment":"customer_authorized_datacenter","driver_license_ref":"TEST ONLY","runtime_image":WORKER,"engine_revision":"test-immutable","profiles":["matmul"]}},"features":{}}
        self.config={"license_policy":{"mode":"commercial","market":"JP","manifest_path":str(self.m),"signature_path":str(self.sig),"public_key_path":str(self.pub),"public_key_sha256":sha(self.pub.read_bytes()),"hub_image":IMG,"worker_image":WORKER,"hub_sbom_path":str(self.hb),"worker_sbom_path":str(self.wb)}}
        self.sign()
        self.t={"t":Policy(1,10,1000000,100,("matmul",))}
        self.w={"w":WorkerPolicy("n",A,"matmul",1000000,1,backend="cuda",engine_revision="test-immutable",runtime_image=WORKER)}
    def tearDown(self):self.temp.cleanup()
    def sign(self):
        self.m.write_text(json.dumps(self.record));subprocess.run(["openssl","dgst","-sha256","-sign",str(self.key),"-out",str(self.sig),str(self.m)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    def compliance(self):return Compliance.from_config(self.config["license_policy"],self.now)
    def test_signed_admission_and_expiry(self):
        now=[self.now];c=self.compliance();h=Hub(":memory:",self.t,self.w,clock=lambda:now[0],compliance=c)
        try:
            s=str(uuid.uuid4())
            with self.assertRaises(BrokerError):h.register("w",s,A,report(driver="wrong"))
            h.register("w",s,A,report());h.submit("t","matmul",P,"a")
            b=h.claim("w",s,"p");self.assertTrue(b["jobs"])
            self.assertFalse(h.summary()["compliance"]["features"]["cost_sla"])
            # Active leases can complete safely, expired review blocks new submissions.
            h.finish("w",s,b["lease"],[{"id":b["jobs"][0]["id"],"status":"succeeded","result":6}],0)
            now[0]+=101
            with self.assertRaises(BrokerError):h.submit("t","matmul",P,"new")
            self.assertFalse(h.summary()["compliance"]["review_valid"])
        finally:h.close()
    def test_tampering_and_market_and_expiry_rejected(self):
        self.m.write_text(self.m.read_text()+" ")
        with self.assertRaises(ValueError):self.compliance()
        self.sign();self.config["license_policy"]["market"]="NOT_COVERED"
        with self.assertRaises(ValueError):self.compliance()
    def test_auxiliary_exact_role_coverage_no_implicit_execution(self):
        from auxiliary_release_gate import verify_auxiliary
        role="vllm-serving";b=self.d/"aux.json";b.write_text(json.dumps(bom(WORKER)))
        with self.assertRaises(ValueError):verify_auxiliary(self.config,{role:b},required=[role],now=self.now)
        e={"reference":"SYNTHETIC ONLY","expires_at":self.now+100}
        self.record["auxiliary_images"]={role:{"image":WORKER,"sbom_sha256":sha(b.read_bytes()),"runtime_review":e,"distribution_review":e,"patent_review":dict(e)}}
        self.sign();r=verify_auxiliary(self.config,{role:b},required=[role],now=self.now)
        self.assertTrue(r["internal_review_passed"]);self.assertFalse(r["legal_clearance_verified"]);self.assertFalse(r["runtime_enabled"])
        with self.assertRaises(ValueError):verify_auxiliary(self.config,{role:b},required=[role,"distributed-nccl"],now=self.now)
        self.record["auxiliary_images"][role]["patent_review"]["expires_at"]=self.now-1;self.sign()
        with self.assertRaises(ValueError):verify_auxiliary(self.config,{role:b},required=[role],now=self.now)
    def test_previous_release_signed_review_rejected(self):
        self.record["product"]="GPU-Fabric-0.33";self.sign()
        with self.assertRaisesRegex(ValueError,"review not for this release"):self.compliance()
    def test_market_fto_schema_v1_or_missing_evidence_rejected(self):
        import copy
        original=copy.deepcopy(self.record)
        for field in ("schema","market_fto_reviews","template_only"):
            self.record=copy.deepcopy(original);del self.record[field];self.sign()
            with self.subTest(field=field),self.assertRaises(ValueError):self.compliance()
        self.record=copy.deepcopy(original);self.record["schema"]="tensorkeel-commercial-review-v1";self.sign()
        with self.assertRaisesRegex(ValueError,"schema v2"):self.compliance()
    def test_market_fto_missing_extra_duplicate_unapproved(self):
        import copy
        original=copy.deepcopy(self.record)
        e=original["market_fto_reviews"]["JP"]
        for markets,fto in ((["JP","CN"],{"JP":e}),(["JP"],{"JP":e,"CN":e}),(["JP","JP"],{"JP":e}),(["WORLD"],{"WORLD":e}),(["JP"],{"JP":{**e,"decision":"pending"}}),(["JP"],{"JP":{**e,"reviewer":" "}})):
            self.record=copy.deepcopy(original);self.record["markets"]=markets;self.record["market_fto_reviews"]=fto;self.sign()
            with self.subTest(markets=markets,fto=fto),self.assertRaises(ValueError):self.compliance()
    def test_market_fto_blocks_expired_future_and_features(self):
        import copy
        original=copy.deepcopy(self.record)
        for field,value in (("expires_at",self.now),("reviewed_at",self.now+1)):
            self.record=copy.deepcopy(original);self.record["market_fto_reviews"]["JP"][field]=value;self.sign()
            with self.subTest(field=field),self.assertRaises(BrokerError):self.compliance()
        self.record=original;self.record["market_fto_reviews"]["JP"]["expires_at"]=self.now+10
        self.record["features"]["cost_sla"]={"reference":"SYNTHETIC ONLY","expires_at":self.now+100};self.sign()
        c=self.compliance();self.assertTrue(c.feature("cost_sla",self.now));self.assertFalse(c.feature("cost_sla",self.now+10))
        self.assertFalse(c.status(self.now+10)["review_valid"])
        self.assertFalse(c.status(self.now+10)["legal_clearance_verified"])
        with self.assertRaises(BrokerError):c.ensure_valid(self.now+10)
    def test_market_fto_expiry_refuses_new_work_allows_completion(self):
        now=[self.now];self.record["market_fto_reviews"]["JP"]["expires_at"]=self.now+10;self.sign()
        h=Hub(":memory:",self.t,self.w,clock=lambda:now[0],compliance=self.compliance())
        try:
            session=str(uuid.uuid4());h.register("w",session,A,report());h.submit("t","matmul",P,"before-expiry")
            b=h.claim("w",session,"p");self.assertTrue(b["jobs"]);now[0]+=11
            with self.assertRaises(BrokerError):h.submit("t","matmul",P,"after-expiry")
            h.finish("w",session,b["lease"],[{"id":b["jobs"][0]["id"],"status":"succeeded","result":6}],0)
            self.assertFalse(h.summary()["compliance"]["review_valid"])
        finally:h.close()
    def test_development_without_reviews_unchanged(self):
        c=Compliance.from_config({"mode":"development"});c.ensure_valid(self.now)
        self.assertTrue(c.feature("cost_sla",self.now));self.assertFalse(c.status(self.now)["review_valid"])
    def test_device_consumer_rejected_even_with_signed_entry(self):
        self.record["devices"][A]["model"]="NVIDIA GeForce RTX TEST";self.sign()
        with self.assertRaises(BrokerError):Hub(":memory:",self.t,self.w,compliance=self.compliance(),clock=lambda:self.now)
    def test_high_risk_features_default_denied(self):
        t={"t":Policy(1,10,1000000,100,("matmul",),routing_mode="cost_sla")}
        with self.assertRaises(BrokerError):Hub(":memory:",t,self.w,compliance=self.compliance(),clock=lambda:self.now)
        with self.assertRaises(BrokerError):Hub(":memory:",self.t,self.w,compliance=self.compliance(),clock=lambda:self.now,retry_pure_matmul=1)
        self.record["features"]["cost_sla"]={"reference":"TEST ONLY","expires_at":self.now+10};self.sign()
        c=self.compliance();self.assertTrue(c.feature("cost_sla",self.now));self.assertFalse(c.feature("cost_sla",self.now+11))
    def test_release_sbom_hash_and_license_gate(self):
        self.assertTrue(gate(self.config,self.hb,self.wb)["internal_gate_passed"])
        self.wb.write_text(json.dumps(bom(WORKER,"LGPL-3.0-only")))
        with self.assertRaises(ValueError):gate(self.config,self.hb,self.wb)
        self.record["worker_sbom_sha256"]=sha(self.wb.read_bytes());self.sign()
        with self.assertRaises(ValueError):gate(self.config,self.hb,self.wb)
        self.record["component_approvals"]={"test-package@1":{"reference":"synthetic LGPL review fixture","expires_at":self.now+100}};self.sign()
        self.assertTrue(gate(self.config,self.hb,self.wb)["internal_gate_passed"])
    def test_commercial_deployment_immutable_images_and_mounts(self):
        c={"admin_token_env":"A","tenants":{"t":{"token_env":"T","weight":1,"max_pending":10,"max_bytes":1000000,"daily_units":100,"profiles":["matmul"]}},"workers":{"w":{"token_env":"W","backend":"cuda","profile":"matmul","node":"n","physical_id":A,"batch_bytes":1000000,"batch_size":1,"runtime_image":WORKER}},"license_policy":{**self.config["license_policy"],"review_secret":"review","evidence_claim":"evidence","tls_secret":"hub-tls","worker_ca_secret":"worker-ca","manifest_path":"/compliance/review.json","signature_path":"/compliance/review.sig","public_key_path":"/compliance/reviewer.pem","hub_sbom_path":"/compliance-evidence/hub.json","worker_sbom_path":"/compliance-evidence/worker.json"}}
        with self.assertRaises(ValueError):ha_pool("ns","mutable:latest",WORKER,c,"tok","pg")
        obj=ha_pool("ns",IMG,WORKER,c,"tok","pg")["items"]
        hub=next(o for o in obj if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")["spec"]["template"]["spec"]["containers"][0]
        self.assertIn("--tls-cert",hub["args"]);self.assertEqual(hub["readinessProbe"]["httpGet"]["scheme"],"HTTPS")
        worker=next(o for o in obj if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-w")["spec"]["template"]["spec"]["containers"][0]
        self.assertTrue(any(a.startswith("https://gf-hub.") for a in worker["args"]))
        self.assertNotIn("--private-test-http",worker["args"])
        self.assertNotIn("hub-tls",[m["name"] for m in worker["volumeMounts"]])
        del c["license_policy"]["tls_secret"]
        with self.assertRaises(ValueError):ha_pool("ns",IMG,WORKER,c,"tok","pg")
        self.assertIn("--commercial",hub["args"]);self.assertNotIn("--retry-pure-matmul",hub["args"])
        self.assertTrue(all(m["readOnly"] for m in hub["volumeMounts"] if m["name"] in ("commercial-review","release-evidence")))
class Model(unittest.TestCase):
    def test_model_manifest_tampering(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);root=p/"model";root.mkdir();f=root/"weights.bin";f.write_bytes(b"fixture bytes");m=p/"manifest.json";digest=create(root,m)
            self.assertTrue(verify(root,m,digest));f.write_bytes(b"changed")
            with self.assertRaises(ValueError):verify(root,m,digest)
    def test_python_sbom_is_not_image_evidence(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"bom.json";data=bom(IMG);data["metadata"]["properties"][0]["value"]="python-environment-only";p.write_text(json.dumps(data))
            with self.assertRaises(ValueError):check_bom(p,sha(p.read_bytes()),IMG)
if __name__=="__main__":unittest.main()

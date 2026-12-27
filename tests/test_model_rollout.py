import json,os,subprocess,sys,tempfile,unittest
from pathlib import Path
from model_install import ModelStore
from model_rollout import preflight,install,status
from serving_launch import make_launch_plan,LaunchJournal
import serving_lifecycle as lc
from test_model_distribution import fixture
from test_serving_lifecycle import fixture as lifecycle_fixture
from test_model_install import safetensors

class Rollout(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        self.stage,self.source,self.repo,self.journal=(self.root/k for k in ("stage","source","repo","journal"))
        for d in (self.stage,self.source,self.repo,self.journal):d.mkdir(mode=0o700)
        fixture(self.stage/"a","a")
        record=ModelStore(self.stage,self.source).plan({"stage_id":"a"})
        spec=lifecycle_fixture(2,1);spec["profile"]=record["profile"];spec["artifact"].update(id=record["artifact_id"],manifest_sha256=record["manifest_sha256"],review_sha256=record["review_sha256"],**{k:record["slice_contract"][k] for k in ("kv_bytes_per_token","max_context","tokenizer_subpath")})
        spec["slots"][0]["cluster_ip"]="10.20.0.8";spec["slots"][1]["cluster_ip"]="10.20.0.9"
        rid,=lc.active_slots(spec);slot=next(x for x in spec["slots"] if x["replica"]==rid)
        endpoint={"engine":"vllm","endpoint":f"https://{lc.deployment_name(spec,slot)}.{spec['namespace']}.svc:8443","model":record["profile"],"upstream_model":record["profile"],"max_inflight":2,"max_context":4096,"capabilities":["chat"],"connect_ip":"10.20.0.8","ca_file":"/operator/ca.pem","token_env":"FIXTURE_TOKEN"}
        plan=make_launch_plan(record,spec,endpoint,"controller",allow_rollback=True,_require_verified=False)
        self.cfg={"schema":"gf-model-rollout-v1","staging_root":str(self.stage),"stage_id":"a","launch":{"schema":"gf-serving-launch-config-v1","journal_root":str(self.journal),"artifact_source_root":str(self.source),"repository_root":str(self.repo),"template":spec,"serving_plane":{"router":{"replicas":{rid:endpoint}},"managed_replicas":{rid:{"controller_id":"controller","identity_sha256":plan["identity_sha256"]}}},"tenant_ids":["tenant"],"pg_dsn_env":"GF_TEST_NO_LAUNCH_DSN","allow_rollback":True}}
    def tearDown(self):
        for base,_,_ in os.walk(self.root):os.chmod(base,0o700)
        self.tmp.cleanup()
    def test_actual_cli_plan_install_status_and_gate(self):
        conf=self.root/"rollout.json";conf.write_text(json.dumps(self.cfg))
        command=[sys.executable,"model_rollout.py","--config",str(conf)]
        p=subprocess.run(command+["plan"],capture_output=True,text=True)
        self.assertEqual(p.returncode,0,p.stderr);plan=json.loads(p.stdout);target=self.root/"plan.json";target.write_text(p.stdout)
        self.assertEqual(list(self.source.iterdir()),[])
        args=["install",str(target),"--confirm-rollout-sha256",plan["rollout_sha256"]]
        self.assertEqual(subprocess.run(command+args,capture_output=True).returncode,2)
        self.assertEqual(list(self.source.iterdir()),[])
        p=subprocess.run(command+args+["--execute"],capture_output=True,text=True);self.assertEqual(p.returncode,0,p.stderr)
        self.assertEqual(json.loads(p.stdout),plan["launch"])
        self.assertEqual(install(self.cfg,plan,plan["rollout_sha256"]),plan["launch"])
        self.assertEqual(status(self.cfg)["phase"],"not_started")
        self.assertEqual(subprocess.run(command+["run",str(target),"--confirm-rollout-sha256",plan["rollout_sha256"],"--execute"],capture_output=True).returncode,2)
        self.assertEqual(status(self.cfg)["phase"],"not_started")
    def test_mutation_refused_and_journal_status_independent_stage(self):
        p=preflight(self.cfg)
        with self.assertRaises(ValueError):install(self.cfg,p,"a"*64)
        safetensors(self.stage/"a/model/model.safetensors",data=b"\1\2\3\4")
        with self.assertRaises(ValueError):install(self.cfg,p,p["rollout_sha256"])
        self.assertEqual(list(self.source.iterdir()),[])
        self.stage.rename(self.root/"archived")
        self.assertEqual(status(self.cfg)["phase"],"not_started")

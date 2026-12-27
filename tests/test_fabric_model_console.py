"""Actual authenticated HTTP integration tests; fake GPU topology and tiny synthetic weights only."""
import hashlib
import http.client
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
import uuid

from fabric_admin import FabricAdmin
from gateway import create_server
from hub import Hub,Policy,WorkerPolicy
from model_admin import ModelAdmin
from model_install import ModelStore
from test_model_install import fixture
from test_rdma_fabric import scenario
from rdma_fabric import discover

class ConsoleLab:
    def __init__(self,root,*,fixture_fabric=True,pg_dsn=None,distribution=False):
        self.root=Path(root);self.stage=self.root/"staged";self.store=self.root/"store"
        self.stage.mkdir();self.store.mkdir();fixture(self.stage/"stage-a")
        nodes,approvals,slots,self.req=scenario(2,1,"rocev2")
        self.req["profile"]="matmul";self.fabric_path=self.root/"fabric.json"
        self.reports={"inventories":nodes,"approvals":approvals}
        self.fabric_path.write_text(json.dumps(self.reports))
        workers={f"gpu-{i}":WorkerPolicy(x["node"],x["gpu_uuid"],"matmul",10**8,1,backend="cuda",trust_domain=x["trust_domain"]) for i,x in enumerate(slots)}
        self.hub=Hub(":memory:",{"tenant":Policy(1,5,10**8,1000,("matmul",),trust_domain="org-a")},workers,pg_dsn=pg_dsn)
        for i,w in workers.items():
            telemetry={"uuid":w.physical_id,"model":"SIMULATION A100","driver":"simulated","mig":"Disabled","total_mib":40960,"free_mib":30000,"temperature_c":40,"util_pct":0}
            self.hub.register(i,str(uuid.uuid4()),w.physical_id,telemetry)
        repo=cache=None
        if distribution:
            repo=self.root/"repository";cache=self.root/"cache";repo.mkdir();cache.mkdir()
        self.models=ModelAdmin(ModelStore(self.stage,self.store),self.hub.model_audit,repo,cache)
        self.fabric=FabricAdmin(self.fabric_path,allow_fixture=fixture_fabric)
        self.roles={"admin":("admin","admin"),"viewer":("viewer","v"),"operator":("operator","op"),"tenant":("tenant","tenant")}
        self.tokens={r:"local-test-fixture-"+uuid.uuid4().hex for r in self.roles}
        self.server=create_server(self.hub,{hashlib.sha256(self.tokens[r].encode()).digest():self.roles[r] for r in self.roles},"127.0.0.1",0,model_admin=self.models,fabric_admin=self.fabric)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    def __enter__(self):return self
    def __exit__(self,*_):
        self.server.shutdown();self.server.server_close();self.thread.join();self.models.stop(10);self.hub.close()
        for base,dirs,files in os.walk(self.root):os.chmod(base,0o700)
    @property
    def url(self):return f"http://127.0.0.1:{self.server.server_port}"
    def request(self,path,role="admin",body=None):
        h={}
        if role:h["Authorization"]="Bearer "+self.tokens[role]
        if body is not None:h["Content-Type"]="application/json"
        c=http.client.HTTPConnection("127.0.0.1",self.server.server_port,timeout=5)
        try:
            c.request("GET" if body is None else "POST",path,None if body is None else json.dumps(body),h)
            r=c.getresponse();return r.status,json.loads(r.read())
        finally:c.close()
    def task(self,action,spec):
        status,r=self.request("/admin/model-center",body={"action":action,"spec":spec})
        if status!=202:raise AssertionError((status,r))
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            status,state=self.request("/admin/model-center")
            job=state["job"]
            if status==200 and job["id"]==r["id"] and job["status"]!="running":return job
            time.sleep(.025)
        raise AssertionError("test operation timed out")

class ConsoleIntegration(unittest.TestCase):
    def test_network_model_flow_roles_and_audit(self):
        with tempfile.TemporaryDirectory() as d,ConsoleLab(d) as lab:
            for role in (None,"tenant"):
                self.assertIn(lab.request("/admin/fabric",role)[0],(401,403))
            for role in ("viewer","operator","tenant"):
                self.assertEqual(lab.request("/admin/model-center",role)[0],403)
                self.assertEqual(lab.request("/admin/model-center",role,{"action":"list","spec":{}})[0],403)
            status,view=lab.request("/admin/fabric","viewer")
            self.assertEqual(status,200);self.assertEqual(len(view["nodes"]),2);self.assertFalse(view["native_rdma"])
            status,plan=lab.request("/admin/fabric-plan","viewer",lab.req)
            self.assertEqual(status,200,plan);self.assertTrue(plan["feasible_local_topology"]);self.assertEqual(plan["scope"],"synthetic_fixture_plan")
            self.assertFalse(plan["rdma_data_path_verified"]);self.assertEqual(len(plan["placements"]),2)
            before=lab.hub.summary()
            lab.hub.node_maintenance("n1",True,"test drain")
            status,plan=lab.request("/admin/fabric-plan","viewer",lab.req)
            self.assertEqual(status,200);self.assertFalse(plan["feasible_local_topology"])
            lab.hub.node_maintenance("n1",False,"test restore")
            self.assertEqual(lab.task("list",{})["result"]["staged"],["stage-a"])
            self.assertEqual(lab.task("plan",{"stage_id":"../bad"})["status"],"failed")
            p=lab.task("plan",{"stage_id":"stage-a"})
            self.assertEqual(p["status"],"succeeded",p)
            wrong=lab.task("install",{"spec":{"stage_id":"stage-a"},"expected_plan_sha256":"0"*64})
            self.assertEqual(wrong["status"],"failed")
            inst=lab.task("install",{"spec":{"stage_id":"stage-a"},"expected_plan_sha256":p["result"]["plan_sha256"]})
            self.assertEqual(inst["status"],"succeeded",inst)
            self.assertTrue(inst["result"]["installed"])
            artifact=inst["result"]["artifact_id"]
            verify=lab.task("verify",{"artifact_id":artifact})
            self.assertTrue(verify["result"]["verified"])
            listed=lab.task("list",{})["result"]["installed"]
            self.assertEqual(listed[0]["artifact_id"],artifact);self.assertFalse(listed[0]["hardware_validated"])
            self.assertTrue(any(e["action"]=="model_install_succeeded" for e in lab.hub.events()))
            self.assertEqual(len(lab.hub.summary()["workers"]),len(before["workers"])) # no model activation
    def test_production_inventory_rejects_fixture_and_stale(self):
        with tempfile.TemporaryDirectory() as d,ConsoleLab(d,fixture_fabric=False) as lab:
            s=lab.request("/admin/fabric")[1];self.assertTrue(s["stale"])
            self.assertEqual(lab.request("/admin/fabric-plan",body=lab.req)[0],400)
            for n in lab.reports["inventories"]:
                n["source"]="operator_independent_linux";n["observed_at"]=time.time()-901
            lab.fabric_path.write_text(json.dumps(lab.reports))
            self.assertTrue(lab.request("/admin/fabric")[1]["stale"])
            self.assertEqual(lab.request("/admin/fabric-plan",body=lab.req)[0],400)
            # Actual local sysfs report under the lab node label (no fake positive
            # capability). Production parser accepts genuine read-only evidence.
            report=discover("n0")
            lab.fabric_path.write_text(json.dumps({"inventories":[report],"approvals":[]}))
            status,view=lab.request("/admin/fabric")
            self.assertEqual(status,200);self.assertFalse(view["stale"])
            self.assertEqual(view["nodes"][0]["source"],"linux_local_readonly")
            self.assertFalse(view["native_rdma"])
    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
    def test_real_pg_model_install_audit_visible_across_hubs(self):
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn,tempfile.TemporaryDirectory() as d,ConsoleLab(d,pg_dsn=dsn) as lab:
            plan=lab.task("plan",{"stage_id":"stage-a"})
            installed=lab.task("install",{"spec":{"stage_id":"stage-a"},"expected_plan_sha256":plan["result"]["plan_sha256"]})
            self.assertEqual(installed["status"],"succeeded")
            peer=Hub("",lab.hub.tenants,lab.hub.workers,pg_dsn=dsn)
            try:
                events=peer.events()
                self.assertTrue(any(e["action"]=="model_install_requested" and e["actor"]=="admin" for e in events))
                self.assertTrue(any(e["action"]=="model_install_succeeded" and e["actor"]=="admin" for e in events))
                self.assertEqual(len(peer.summary()["workers"]),2)
            finally:peer.close()
if __name__=="__main__":unittest.main()

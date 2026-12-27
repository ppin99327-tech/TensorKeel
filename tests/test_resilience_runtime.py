"""Actual durable ledger gates, synthetic fault-domain topology/engine observations."""
import copy
import os
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from resilience_runtime import RecoveryJournal,plan_recovery,initialize,validate_plan
from serving_controller import replica_identity
from serving_plane import Ledger,PlaneError
import serving_gate as gate
from test_serving_lifecycle import fixture


def config():
    s=fixture(6,6);s["min_available"]=2
    topology=[{"replica":x["replica"],"node":x["node"],"rack":"rack-"+str(i//2),
              "power_domain":"power-"+str(i//2),"network_domain":"net-"+str(i//4),"site":"site-a"}
              for i,x in enumerate(s["slots"])]
    selectors=[{"kind":"node","value":"node000"},{"kind":"network_domain","value":"net-0"}]
    return s,topology,selectors


class Lab:
    def __init__(self,pg=None):
        self.spec,topology,selectors=config()
        self.plan=plan_recovery(self.spec,topology,selectors,controller_id="dr-control")
        self.local_now=[1000.]
        self.ledger=Ledger({"managed_replicas":{x["replica"]:{"identity_sha256":replica_identity(self.spec,x["replica"]),"controller_id":"dr-control"} for x in self.spec["slots"]}},
                           pg_dsn=pg,clock=lambda:self.local_now[0])
        self.pg=bool(pg);self.tmp=tempfile.TemporaryDirectory();self.j=RecoveryJournal(Path(self.tmp.name)/"journal.json")
        self.ready={x["replica"]:True for x in self.spec["slots"]}
        for rid in self.ready:
            s=gate.status(self.ledger,rid)
            action={"action_id":"initial-"+rid,"fence":1,"verb":"activate","replica":rid,"identity_sha256":s["identity_sha256"],
                    "plan_sha256":self.plan["plan_sha256"],"expected_revision":0,"controller_id":"dr-control",
                    "evidence":{"observed_at":self.now(),"identity_sha256":s["identity_sha256"],"plan_sha256":self.plan["plan_sha256"],"kubernetes_ready":True,"private_service":True}}
            gate.execute(self.ledger,action,health_verified=True)
        self.j.initialize(initialize(self.plan,operator="operator",mode="fixture",confirm_plan_sha256=self.plan["plan_sha256"],now=self.now()))
        self.actions=[]
    def now(self):
        if self.pg:return time.time()
        self.local_now[0]+=1
        return self.local_now[0]
    def obs(self):
        rows={}
        for rid in self.ready:
            s=gate.status(self.ledger,rid);healthy=self.ready[rid]
            rows[rid]={"identity_sha256":s["identity_sha256"],"controller_id":s["controller_id"],"approved":True,
                       "identity_verified":healthy,"ready":healthy,"healthy":healthy,"private_service":healthy,
                       "admission":s["state"],"gate_revision":s["revision"],"gate_fence":s["fence"],
                       "inflight":s["inflight"],"uncertain":s["uncertain"],"apply_intent":bool(s["apply_intent"])}
        return {"source":"fixture","observed_at":self.now(),"plan_sha256":self.plan["plan_sha256"],
                "dependencies":{"ledger_ready":self.ledger.ready(),"router_observed":True},"replicas":rows}
    def act(self,a):
        self.actions.append(a)
        return gate.execute(self.ledger,a,health_verified=self.ready[a["replica"]])
    def tick(self,adapter=None):
        o=self.obs();return self.j.tick(o,adapter or self.act,now=self.now())
    def request(self,rid,key):
        p={"max_inflight":32,"minute_requests":100,"daily_requests":1000,"daily_tokens":100000}
        j,_=self.ledger.reserve("tenant","chat-model","chat",key,100,p,{"max_inflight":64})
        try:self.ledger.bind(j,rid,8)
        except PlaneError:self.ledger.reject(j);raise
        return j
    def clearance(self):
        return {"observed_at":self.now(),"plan_sha256":self.plan["plan_sha256"],"selectors":self.plan["selectors"],"dependency_review_sha256":"a"*64,
                "faults_cleared":True,"dependencies_verified":{"database":True,"storage":True,"network":True,"gpu":True,"model":True}}
    def close(self):
        self.ledger.close();self.tmp.cleanup()


class ResilienceRuntimeTests(unittest.TestCase):
    def exercise(self,pg=None):
        l=Lab(pg);self.addCleanup(l.close)
        self.assertEqual(l.plan["affected"],["r000","r001","r002","r003"])
        self.assertEqual(l.plan["survivors"],["r004","r005"])
        self.assertTrue(l.plan["capacity_floor_predicted"])
        # A running and an uncertain receipt survive fault-domain fencing.
        running=l.request("r000","running");unknown=l.request("r002","unknown");l.ledger.uncertain(unknown)
        for r in l.plan["affected"]:l.ready[r]=False
        for _ in l.plan["affected"]:self.assertEqual(l.tick()["reason"],"gate_ack")
        self.assertEqual(l.tick()["reason"],"awaiting_durable_receipt_drain")
        for r in l.plan["affected"]:
            self.assertEqual(gate.status(l.ledger,r)["state"],"draining")
            with self.assertRaises(PlaneError):l.request(r,"blocked-"+r)
        # Unaffected domain continues new work using real ledger admission.
        survivor=l.request("r004","surviving")
        l.ledger.settle(survivor,{"input_tokens":2,"output_tokens":3},{"wall_s":0.1})
        l.ledger.settle(running,{"input_tokens":2,"output_tokens":3},{"wall_s":0.1})
        self.assertEqual(l.tick()["reason"],"awaiting_durable_receipt_drain")
        l.ledger.reconcile(unknown,"operator",True,"fixture independently confirms request stopped")
        self.assertEqual(l.tick()["reason"],"fenced_awaiting_reviewed_recovery")
        bad=l.clearance();bad["dependencies_verified"]["storage"]=False
        with self.assertRaises(ValueError):l.j.arm_resume(bad,operator="operator",confirm_plan_sha256=l.plan["plan_sha256"],expected_revision=l.j.read()["revision"],now=l.now())
        l.j.arm_resume(l.clearance(),operator="operator",confirm_plan_sha256=l.plan["plan_sha256"],expected_revision=l.j.read()["revision"],now=l.now())
        self.assertEqual(l.tick()["reason"],"awaiting_exact_recovered_replica")
        for rid in l.plan["affected"]:l.ready[rid]=True
        for _ in l.plan["affected"]:self.assertEqual(l.tick()["reason"],"gate_ack")
        self.assertEqual(l.tick()["reason"],"complete")
        self.assertEqual(len(l.actions),8)
        self.assertTrue(all(gate.status(l.ledger,r)["state"]=="active" for r in l.ready))
        after=l.request("r000","new_after_recovery")
        l.ledger.settle(after,{"input_tokens":2,"output_tokens":3},{"wall_s":0.2})
        state=l.j.read()
        self.assertEqual(len(state["resumed"]),4)
        # No request was replayed; original uncertain record remains reconciled.
        with l.ledger.tx():
            self.assertEqual(l.ledger.db.execute("SELECT state FROM gf_serving_receipts WHERE id=?",(unknown,)).fetchone()[0],"reconciled")
    def test_local_transactional_ledger_two_logical_domains(self):self.exercise()
    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real isolated PostgreSQL DSN absent")
    def test_real_postgresql_two_logical_domains(self):
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            # Close before leaving disposable schema.
            original=self.addCleanup;cleanups=[]
            self.addCleanup=lambda f,*args,**kw:cleanups.append(lambda:f(*args,**kw))
            try:self.exercise(dsn)
            finally:
                for c in reversed(cleanups):c()
                self.addCleanup=original

    def test_maintenance_capacity_guard_and_incident_override(self):
        s,t,sel=config();s["min_available"]=3
        p=plan_recovery(s,t,sel,controller_id="dr-control",mode="maintenance")
        self.assertFalse(p["capacity_floor_predicted"])
        with self.assertRaises(ValueError):initialize(p,operator="op",confirm_plan_sha256=p["plan_sha256"])
        p=plan_recovery(s,t,sel,controller_id="dr-control",mode="incident")
        self.assertEqual(initialize(p,operator="op",confirm_plan_sha256=p["plan_sha256"])["phase"],"fencing")

    def test_crash_after_durable_deny_requires_reconcile_not_retry(self):
        l=Lab();self.addCleanup(l.close)
        class Crash(BaseException):pass
        def crash(a):l.act(a);raise Crash()
        with self.assertRaises(Crash):l.tick(crash)
        self.assertIsNotNone(l.j.read()["issued"])
        self.assertEqual(l.tick()["reason"],"hold")
        self.assertEqual(len(l.actions),1)
        state=l.j.reconcile_hold(l.obs(),operator="operator",confirm_plan_sha256=l.plan["plan_sha256"],
                                  expected_revision=l.j.read()["revision"],now=l.now())
        self.assertEqual(state["phase"],"fencing");self.assertIsNone(state["issued"])
        l.tick()
        self.assertEqual(len(l.actions),2)
        self.assertNotEqual(l.actions[0]["replica"],l.actions[1]["replica"])

    def test_stale_malformed_and_dependency_health_no_action(self):
        l=Lab();self.addCleanup(l.close)
        o=l.obs();o["observed_at"]-=100
        self.assertEqual(l.j.tick(o,l.act,now=l.now())["reason"],"invalid_observation")
        o=l.obs();o["dependencies"]["ledger_ready"]=False
        self.assertEqual(l.j.tick(o,l.act,now=l.now())["reason"],"ledger_unavailable_no_confirmed_gate_change")
        self.assertEqual(l.actions,[])
        p=copy.deepcopy(l.plan);p["affected"]=[]
        with self.assertRaises(ValueError):validate_plan(p)

    def test_cli_plan_initialize_status(self):
        s,t,sel=config()
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);paths=[root/x for x in ("spec","topology","selectors")]
            for p,v in zip(paths,(s,t,sel)):p.write_text(json.dumps(v))
            def run(*args):return json.loads(subprocess.check_output([sys.executable,"resilience_runtime.py",*map(str,args)],text=True))
            p=run("plan",*paths,"--controller-id","dr-control");self.assertEqual(len(p["affected"]),4)
            file=root/"plan";file.write_text(json.dumps(p));journal=root/"journal"
            r=run("init",journal,file,"--operator","op","--confirm-plan-sha256",p["plan_sha256"],"--fixture")
            self.assertEqual(r["phase"],"fencing")
            self.assertEqual(run("status",journal)["revision"],0)


if __name__=="__main__":unittest.main()

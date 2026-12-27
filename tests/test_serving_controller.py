import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from serving_controller import (StateStore,new_controller,replica_identity,
    FixtureAdapter,LifecycleApplyAdapter)
from serving_lifecycle import new_state,active_slots
from test_serving_lifecycle import fixture


POLICY={"min_replicas":1,"max_replicas":4,"queue_high":8,"queue_low":0,
        "consecutive":2,"cooldown_s":30,"last_scale_at":0}


class RuntimeFixture:
    def __init__(self,spec,controller_id="c1"):
        active=active_slots(spec);self.actions=[];self.rows={}
        for slot in spec["slots"]:
            rid=slot["replica"];up=rid in active
            self.rows[rid]={"approved":True,"identity_sha256":replica_identity(spec,rid),
                            "identity_verified":up,"healthy":up,"private_service":up,
                            "kubernetes_desired":int(up),"kubernetes_ready":int(up),
                            "admission":"active" if up else "inactive","inflight":0,"uncertain":0,
                            "gate_fence":0,"gate_revision":0,"controller_id":controller_id}
    def observe(self,ts,generation=1,waiting=12,running=0):
        return {"source":"fixture","observed_at":ts,"generation":generation,"waiting":waiting,
                "running":running,"replicas":copy.deepcopy(self.rows)}
    def __call__(self,action):
        self.actions.append(action)
        r=self.rows[action["replica"]]
        if action["verb"]=="apply":
            if action["phase"]=="apply_start":
                self.assert_inactive(r);r["kubernetes_desired"]=1
            else:
                self.assert_inactive(r);assert r["inflight"]==r["uncertain"]==0
                r.update(kubernetes_desired=0,kubernetes_ready=0,healthy=False,identity_verified=False,private_service=False)
        else:
            assert action["expected_revision"]==r["gate_revision"]
            assert action["fence"]>r["gate_fence"]
            r["gate_revision"]+=1;r["gate_fence"]=action["fence"]
            if action["verb"]=="deny":r["admission"]="draining"
            elif action["verb"]=="activate":
                assert r["healthy"] and r["identity_verified"] and r["private_service"] and r["kubernetes_ready"]==1
                r["admission"]="active"
            else:
                assert r["inflight"]==r["uncertain"]==0 and r["kubernetes_desired"]==r["kubernetes_ready"]==0
                r["admission"]="inactive"
        return {"action_id":action["action_id"],"fence":action["fence"],"outcome":"confirmed","receipt":"fixture-"+action["verb"]}
    @staticmethod
    def assert_inactive(r):assert r["admission"] in ("disabled","inactive","draining")


class ControllerTests(unittest.TestCase):
    def make(self,n=2):
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        s=fixture(4,n);store=StateStore(Path(t.name)/"controller.json")
        store.initialize(new_controller(new_state(s),POLICY,controller_id="c1",mode="fixture",now=1000))
        return store,RuntimeFixture(s)

    def tick(self,store,rt,ts,**kw):
        return store.tick(rt.observe(ts,**kw),rt,now=ts)

    def test_up_waits_exact_health_and_durable_activation(self):
        st,rt=self.make()
        self.assertIsNone(self.tick(st,rt,1000)["action"])
        self.assertEqual(self.tick(st,rt,1006)["reason"],"wait_ready")
        assert len(rt.actions)==1
        rid=rt.actions[0]["replica"];r=rt.rows[rid]
        self.assertEqual(r["admission"],"inactive")
        self.assertEqual(self.tick(st,rt,1012)["reason"],"waiting_for_reviewed_engine")
        r.update(kubernetes_ready=1,healthy=True,identity_verified=True)
        self.assertEqual(self.tick(st,rt,1018)["reason"],"waiting_for_reviewed_engine") # private service unverified
        r["private_service"]=True
        self.assertEqual(self.tick(st,rt,1024)["reason"],"wait_active")
        self.assertEqual(rt.actions[-1]["verb"],"activate")
        self.assertEqual(self.tick(st,rt,1030)["reason"],"scale_complete")
        self.assertEqual(st.read()["lifecycle"]["history"][-1]["spec"]["replicas"],3)
        self.assertEqual(self.tick(st,rt,1036,generation=2)["reason"],"cooldown")

    def test_down_waits_durable_uncertain_receipts_and_stop_gate(self):
        st,rt=self.make()
        self.tick(st,rt,1000,waiting=0)
        self.assertEqual(self.tick(st,rt,1006,waiting=0)["reason"],"wait_drain")
        rid=rt.actions[-1]["replica"];r=rt.rows[rid]
        self.assertEqual(r["admission"],"draining")
        r["uncertain"]=1
        self.assertEqual(self.tick(st,rt,1012,waiting=0)["reason"],"waiting_for_durable_inflight_drain")
        r["uncertain"]=0;r["inflight"]=1
        self.assertEqual(self.tick(st,rt,1018,waiting=0)["reason"],"waiting_for_durable_inflight_drain")
        r["inflight"]=0
        self.assertEqual(self.tick(st,rt,1024,waiting=0)["reason"],"wait_stopped")
        self.assertEqual(rt.actions[-1]["verb"],"apply")
        # Actual 0/0 observation precedes durable stop.
        self.assertEqual(self.tick(st,rt,1030,waiting=0)["reason"],"wait_inactive")
        self.assertEqual(rt.actions[-1]["verb"],"stop")
        self.assertEqual(self.tick(st,rt,1036,waiting=0)["reason"],"scale_complete")
        self.assertEqual(st.read()["lifecycle"]["history"][-1]["spec"]["replicas"],1)

    def test_uncertain_apply_never_retries_and_manual_reconcile(self):
        st,rt=self.make()
        self.tick(st,rt,1000)
        class Broken:
            def __call__(self,action):raise RuntimeError("ambiguous API")
        r=st.tick(rt.observe(1006),Broken(),now=1006)
        self.assertEqual(r["reason"],"manual_hold")
        self.assertEqual(self.tick(st,rt,1012)["reason"],"manual_hold")
        rev=st.read()["revision"]
        with self.assertRaises(ValueError):st.reconcile(rt.observe(1018),choice="desired",expected_revision=rev,confirmed=True,now=1018)
        resolved=st.reconcile(rt.observe(1018),choice="previous",expected_revision=rev,confirmed=True,now=1018)
        self.assertIsNone(resolved["hold"]);self.assertIsNone(resolved["wave"])
        self.assertEqual(resolved["lifecycle"]["generation"],1)

    def test_crash_issued_marker_prevents_automatic_replay(self):
        st,rt=self.make();self.tick(st,rt,1000)
        class Crash(BaseException):pass
        def crash(_):raise Crash()
        with self.assertRaises(Crash):st.tick(rt.observe(1006),crash,now=1006)
        self.assertIsNotNone(st.read()["wave"]["issued"])
        self.assertEqual(self.tick(st,rt,1012)["reason"],"manual_hold")
        self.assertEqual(len(rt.actions),0)

    def test_stale_wrong_source_identity_health_and_cas(self):
        st,rt=self.make()
        r=rt.observe(800)
        self.assertEqual(st.tick(r,rt,now=1000)["reason"],"invalid_observation")
        r=rt.observe(1000);r["source"]="operator_actual"
        self.assertEqual(st.tick(r,rt,now=1000)["reason"],"invalid_observation")
        self.tick(st,rt,1000)
        self.assertEqual(self.tick(st,rt,1000)["reason"],"duplicate_or_old_observation")
        with self.assertRaises(ValueError):st.tick(rt.observe(1006),rt,now=1006,expected_revision=0)
        r=rt.observe(1006);r["replicas"]["r000"]["identity_sha256"]="bad"
        self.assertEqual(st.tick(r,rt,now=1006)["reason"],"invalid_observation")
        rt.rows["r000"]["healthy"]=False
        self.assertEqual(self.tick(st,rt,1012)["reason"],"unhealthy_or_reconcile_required")
        self.assertEqual(len(rt.actions),0)

    def test_adapter_default_not_live_and_explicit_gate_fields(self):
        a=LifecycleApplyAdapter(lambda _:self.fail("unexpected callback"),context="lab-kind",namespace="serving")
        action={"source":"operator_actual","action_id":"abc","fence":4,"verb":"deny"}
        self.assertEqual(a(action)["outcome"],"rejected")
        seen=[]
        action.update(replica="r000",identity_sha256="x",plan_sha256="y",expected_revision=1,controller_id="c1",evidence={})
        a=LifecycleApplyAdapter(lambda x:seen.append(x) or {"action_id":"abc","fence":4,"outcome":"confirmed","receipt":"gate"},
                              context="lab-kind",namespace="serving",execute=True)
        self.assertEqual(a(action)["outcome"],"confirmed")
        self.assertEqual(set(seen[0]),{"action_id","fence","verb","replica","identity_sha256","plan_sha256","expected_revision","controller_id","evidence"})

    def test_real_local_gate_ledger_with_controller_fixture(self):
        # Real transactional serving gate; K8s and engine health remain synthetic.
        from serving_plane import Ledger
        import serving_gate
        spec=fixture(4,2);rt=RuntimeFixture(spec);now=[1000.]
        managed={rid:{"identity_sha256":row["identity_sha256"],"controller_id":"c1"} for rid,row in rt.rows.items()}
        ledger=Ledger({"managed_replicas":managed},clock=lambda:now[0]);self.addCleanup(ledger.close)
        for rid in active_slots(spec):
            st=serving_gate.status(ledger,rid);identity=st["identity_sha256"]
            ac={"action_id":"initial-"+rid,"fence":1,"verb":"activate","replica":rid,"identity_sha256":identity,
                "plan_sha256":"e"*64,"expected_revision":0,"controller_id":"c1",
                "evidence":{"observed_at":now[0],"identity_sha256":identity,"plan_sha256":"e"*64,"kubernetes_ready":True,"private_service":True}}
            self.assertEqual(serving_gate.execute(ledger,ac,True)["outcome"],"confirmed")
        def refresh():
            for rid,r in rt.rows.items():
                g=serving_gate.status(ledger,rid)
                r.update(admission=g["state"],gate_fence=g["fence"],gate_revision=g["revision"],inflight=g["inflight"],uncertain=g["uncertain"])
        gate_fields=("action_id","fence","verb","replica","identity_sha256","plan_sha256","expected_revision","controller_id","evidence")
        receipt_fields={"replica","identity_sha256","controller_id","state","revision","fence","updated","inflight","uncertain"}
        def adapter(action):
            if action["verb"]=="apply":
                serving_gate.begin_apply(ledger,action)
                rt(action)
                serving_gate.finish_apply(ledger,action,confirmed=True)
                return {"action_id":action["action_id"],"fence":action["fence"],"outcome":"confirmed","receipt":"fixture-kube-accepted"}
            r=serving_gate.execute(ledger,{k:action[k] for k in gate_fields},health_verified=True)
            r["receipt"]={k:v for k,v in r["receipt"].items() if k in receipt_fields}
            return r
        with tempfile.TemporaryDirectory() as td:
            st=StateStore(Path(td)/"controller.json")
            st.initialize(new_controller(new_state(spec),POLICY,controller_id="c1",mode="fixture",now=1000))
            def tick(ts):
                now[0]=ts;refresh();return st.tick(rt.observe(ts,waiting=0),adapter,now=ts)
            tick(1000)
            self.assertEqual(tick(1006)["reason"],"wait_drain")
            self.assertEqual(tick(1012)["reason"],"wait_stopped")
            self.assertEqual(tick(1018)["reason"],"wait_inactive")
            self.assertEqual(tick(1024)["reason"],"scale_complete")
            self.assertEqual(st.read()["lifecycle"]["generation"],2)
            self.assertEqual(len([rid for rid in rt.rows if serving_gate.status(ledger,rid)["state"]=="active"]),1)

    def test_fixture_cli_status_and_tick(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);s=fixture(4,2);rt=RuntimeFixture(s);l=p/"lifecycle.json";policy=p/"policy.json";ctl=p/"controller.json"
            l.write_text(json.dumps(new_state(s)));policy.write_text(json.dumps(POLICY))
            def run(*a):return json.loads(subprocess.check_output([sys.executable,"serving_controller.py",*map(str,a)],text=True))
            run("init",ctl,l,policy,"--fixture","--controller-id","c1")
            self.assertEqual(run("status",ctl)["mode"],"fixture")
            o=p/"obs.json";o.write_text(json.dumps(rt.observe(1000)))
            self.assertEqual(run("fixture-tick",ctl,o,"--now",1000)["reason"],"insufficient_fresh_observation")


if __name__=="__main__":unittest.main()

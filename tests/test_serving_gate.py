"""Real HTTP fixture + actual shared PostgreSQL gate checks when DSN configured."""
import concurrent.futures,os,time,unittest
from serving_plane import ServingPlane,PlaneError
from serving_engines import RouterError
from test_serving_integration import config
from test_serving_engines import Fixture
IDENTITY="a"*64;PLAN="b"*64
def req():return {"operation":"chat","model":"chat-model","input":[{"role":"user","content":"reviewed"}],"stream":False,"max_tokens":16}
def action(p,verb,aid,**ev):
    st=p.gate_status("engine-a")
    a={"action_id":aid,"fence":st["fence"]+1,"verb":verb,"replica":"engine-a","identity_sha256":IDENTITY,"plan_sha256":PLAN,"expected_revision":st["revision"],"controller_id":"controller-a"}
    if verb!="deny":a["evidence"]={"observed_at":p.ledger.clock() if not p.ledger.pg else time.time(),"identity_sha256":IDENTITY,"plan_sha256":PLAN,"kubernetes_ready":True,"private_service":True,**ev}
    return a
class GateTests(unittest.TestCase):
    def setup(self,pg=None):
        a=Fixture("up-a");b=Fixture("up-b");self.addCleanup(a.close);self.addCleanup(b.close)
        c=config(a,b);c["managed_replicas"]={"engine-a":{"identity_sha256":IDENTITY,"controller_id":"controller-a"}}
        p=ServingPlane(c,("team-a","team-b"),pg_dsn=pg);self.addCleanup(p.close);p.router.refresh_health()
        return p,c,a
    def test_initial_disabled_exact_activation_and_ledger_fencing(self):
        p,_,a=self.setup();self.assertEqual(p.gate_status("engine-a")["state"],"inactive")
        with self.assertRaises(RouterError):p.invoke("team-a",req(),"disabled")
        self.assertEqual(len(a.posts),0)
        invalid=action(p,"activate","wrong");invalid["identity_sha256"]="c"*64
        self.assertEqual(p.gate(invalid)["outcome"],"rejected")
        stale=action(p,"activate","stale",observed_at=time.time()-60)
        self.assertEqual(p.gate(stale)["outcome"],"rejected")
        a.health=False;self.assertEqual(p.gate(action(p,"activate","unhealthy"))["outcome"],"rejected");a.health=True
        ac=action(p,"activate","activate-1");res=p.gate(ac);self.assertEqual(res["outcome"],"confirmed")
        self.assertEqual(p.gate(ac),res)
        self.assertEqual(p.invoke("team-a",req(),"run")["text"],"fixture")
        dn=action(p,"deny","drain");self.assertEqual(p.gate(dn)["receipt"]["state"],"draining")
        with self.assertRaises(RouterError):p.invoke("team-a",req(),"denied")
        self.assertEqual(len(a.posts),1)
        wrong=action(p,"stop","not-stopped")
        self.assertEqual(p.gate(wrong)["outcome"],"rejected")
        st=action(p,"stop","stopped",observed_stopped=True)
        self.assertEqual(p.gate(st)["receipt"]["state"],"inactive")
        self.assertEqual(p.gate({**st,"fence":999})["outcome"],"rejected")
    def test_drain_cannot_stop_inflight_or_uncertain(self):
        p,_,a=self.setup();self.assertEqual(p.gate(action(p,"activate","active"))["outcome"],"confirmed")
        rid,_=p._admit("team-a",req(),"manual-pending");res=p._reserve("team-a",req(),rid)
        try:
            self.assertEqual(p.gate(action(p,"deny","deny"))["receipt"]["inflight"],1)
            self.assertEqual(p.gate(action(p,"stop","stop1",observed_stopped=True))["outcome"],"rejected")
            p.ledger.uncertain(rid)
            self.assertEqual(p.gate_status("engine-a")["uncertain"],1)
            self.assertEqual(p.gate(action(p,"stop","stop2",observed_stopped=True))["outcome"],"rejected")
            p.ledger.reconcile(rid,"admin",True,"fixture verified stopped")
            self.assertEqual(p.gate(action(p,"stop","stop3",observed_stopped=True))["outcome"],"confirmed")
        finally:p.router.release(res)
    def test_apply_begin_blocks_activation_and_ambiguous_restart(self):
        from serving_gate import begin_apply,finish_apply,GateError
        p,_,a=self.setup();start=action(p,"deny","apply-1")
        start["verb"]="apply"
        self.assertEqual(begin_apply(p.ledger,start)["state"],"applying")
        with self.assertRaises(GateError):begin_apply(p.ledger,start)
        # Even a healthy engine and fresh reviewed observation cannot activate
        # with a durable external apply intent still unresolved.
        self.assertEqual(p.gate(action(p,"activate","blocked"))["outcome"],"rejected")
        self.assertEqual(p.gate_status("engine-a")["apply_intent"]["action_id"],"apply-1")
        with self.assertRaises(GateError):finish_apply(p.ledger,start,confirmed=False)
        self.assertEqual(p.gate_status("engine-a")["state"],"applying")
        finish_apply(p.ledger,start,confirmed=True)
        st=p.gate_status("engine-a");self.assertEqual(st["state"],"inactive");self.assertEqual(st["last_action_id"],"apply-1");self.assertEqual(st["plan_sha256"],PLAN)
        self.assertEqual(p.gate(action(p,"activate","after-verified"))["outcome"],"confirmed")
    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
    def test_cross_hub_gate_atomic_with_binding(self):
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            # clean up inside schema lifetime
            a=Fixture("up-a");b=Fixture("up-b")
            c=config(a,b);c["managed_replicas"]={"engine-a":{"identity_sha256":IDENTITY,"controller_id":"controller-a"}}
            p=ServingPlane(c,("team-a","team-b"),pg_dsn=dsn);q=ServingPlane(c,("team-a","team-b"),pg_dsn=dsn)
            try:
                p.router.refresh_health();q.router.refresh_health()
                self.assertEqual(p.gate(action(p,"activate","start"))["outcome"],"confirmed")
                rid,_=q._admit("team-a",req(),"pending")
                # Snapshot on q is stale after p denies; DB binding must recheck.
                reservation=q.router.reserve("team-a",req(),allowed_replicas={"engine-a"})
                self.assertEqual(p.gate(action(p,"deny","drain"))["outcome"],"confirmed")
                with self.assertRaises(PlaneError):q.ledger.bind(rid,"engine-a",4)
                q.router.release(reservation);q.ledger.reject(rid)
                self.assertEqual(q.gate_status("engine-a")["state"],"draining")
                self.assertEqual(len(a.posts),0)
                self.assertEqual(q.gate(action(q,"stop","stop",observed_stopped=True))["outcome"],"confirmed")
            finally:q.close();p.close();a.close();b.close()
if __name__=="__main__":unittest.main()

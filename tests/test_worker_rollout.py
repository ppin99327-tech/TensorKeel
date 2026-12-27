import copy,hashlib,json,os,tempfile,threading,unittest,uuid,urllib.request,urllib.error
from pathlib import Path
from hub import Hub,session_digest
from broker import BrokerError
from gateway import create_server
from deploy.helm_values import render
from deploy.worker_rollout import plan
from test_ha import workers,tenants,P
from test_pg_real_extended import isolated

def new():return str(uuid.uuid4())
def begin(h,id,session,w="one",minimum=1):return h.rollout_begin(w,id,session_digest(session),minimum,"test stage")
def complete(h,id,session,w="one",unknown=False):return h.rollout_complete(w,id,session_digest(session),True,unknown,"verified test process and image")
def enroll(h):
    a,b=new(),new();h.register("one",a,"demo-cpu-1");h.register("two",b,"demo-cpu-2");return a,b

class Plan(unittest.TestCase):
    def test_exact_single_image_change_and_backout(self):
        c=json.loads(Path("cluster.example.json").read_text());old="private/worker@sha256:"+"a"*64;fresh="private/worker@sha256:"+"b"*64
        a=render(c,"demo","private/hub@sha256:"+"c"*64,"secret",old,"pg")
        b=render(c,"demo","private/hub@sha256:"+"c"*64,"secret",fresh,"pg")
        s=plan(a,b,"worker-a");self.assertEqual(s["rollback"],a)
        changes=[o["metadata"]["name"] for o,n in zip(a["objects"],s["values"]["objects"]) if o!=n]
        self.assertEqual(changes,["gf-worker-a"])
        final=plan(s["values"],b,"worker-b")
        self.assertEqual(final["values"],b)
    def test_reject_other_changes_untrusted_tags_and_wrong_worker(self):
        c=json.loads(Path("cluster.example.json").read_text());a=render(c,"demo","hub","secret","gpu-fabric:old","pg");b=render(c,"demo","hub","secret","gpu-fabric:new","pg")
        with self.assertRaises(ValueError):plan(a,b,"worker-a")
        with self.assertRaises(ValueError):plan(a,b,"unknown",True)
        for change in ("hub","scale","args","config"):
            bad=copy.deepcopy(b)
            if change=="hub":next(o for o in bad["objects"] if o["metadata"]["name"]=="gf-hub" and o["kind"]=="Deployment")["spec"]["template"]["spec"]["containers"][0]["image"]="other"
            if change=="scale":next(o for o in bad["objects"] if o["metadata"]["name"]=="gf-worker-a")["spec"]["replicas"]=2
            if change=="args":next(o for o in bad["objects"] if o["metadata"]["name"]=="gf-worker-a")["spec"]["template"]["spec"]["containers"][0]["args"].append("--unknown")
            if change=="config":next(o for o in bad["objects"] if o["metadata"]["name"]=="gf-config")["data"]["config.json"]="{}"
            with self.subTest(change=change),self.assertRaises((ValueError,KeyError)):plan(a,bad,"worker-a",True)
    def test_commercial_rejected(self):
        c=json.loads(Path("cluster.example.json").read_text());a=render(c,"demo","hub","secret","gpu-fabric:old","pg")
        b=copy.deepcopy(a);cfg=next(o for o in b["objects"] if o["metadata"]["name"]=="gf-config")
        c["license_policy"]={"mode":"commercial"};cfg["data"]["config.json"]=json.dumps(c)
        with self.assertRaises(ValueError):plan(b,b,"worker-a",True)

class Guard(unittest.TestCase):
    def test_active_drain_clean_receipt_and_new_session_resume(self):
        h=Hub(":memory:",tenants(),workers())
        try:
            a,b=enroll(h);rid=new();j=h.submit("a","matmul",P,"one");lease=h.claim("one",a,"poll")["lease"]
            self.assertFalse(begin(h,rid,a)["duplicate"]);self.assertTrue(begin(h,rid,a)["duplicate"])
            self.assertTrue(h.rollout_status()["active"]["rollout_id"]==rid)
            with self.assertRaises(BrokerError):h.maintenance("one",False,"bypass")
            with self.assertRaises(BrokerError):begin(h,new(),b,"two")
            with self.assertRaises(BrokerError):complete(h,rid,a)
            h.finish("one",a,lease,[{"id":j,"status":"succeeded","result":[[6]]}],.1)
            other=h.submit("a","matmul",P,"two");self.assertFalse(h.claim("one",a,"drained")["jobs"])
            pair=h.claim("two",b,"other");self.assertEqual(pair["jobs"][0]["id"],other)
            h.finish("two",b,pair["lease"],[{"id":other,"status":"succeeded","result":[[6]]}],.1)
            h.depart("one",a);status=h.rollout_status()["active"];self.assertTrue(status["old_clean_departure"]);self.assertTrue(status["old_session_revoked"])
            fresh=new();h.register("one",fresh,"demo-cpu-1")
            with self.assertRaises(BrokerError):h.register("one",a,"demo-cpu-1")
            with self.assertRaises(BrokerError):complete(h,rid,new())
            self.assertFalse(complete(h,rid,fresh)["duplicate"]);self.assertTrue(complete(h,rid,fresh)["duplicate"])
            self.assertIsNone(h.rollout_status()["active"])
            self.assertTrue(begin(h,rid,a)["duplicate"])
            self.assertFalse(h.rollout_status()["workers"][0]["drained"])
        finally:h.close()
    def test_capacity_and_fingerprint_rejected(self):
        h=Hub(":memory:",tenants(),workers())
        try:
            a,b=enroll(h)
            with self.assertRaises(BrokerError):begin(h,new(),new())
            with self.assertRaises(BrokerError):begin(h,new(),a,minimum=2)
            h.maintenance("two",True,"no other capacity")
            with self.assertRaises(BrokerError):begin(h,new(),a)
            self.assertIsNone(h.rollout_status()["active"])
            self.assertFalse(h.rollout_status()["workers"][0]["drained"])
        finally:h.close()
    def test_unknown_active_lease_never_replayed_during_rollout(self):
        clock=[1000];h=Hub(":memory:",tenants(),workers(),clock=lambda:clock[0],timeout=5,retry_pure_matmul=1)
        try:
            a,b=enroll(h);jid=h.submit("a","matmul",P,"unknown");l=h.claim("one",a,"poll")
            rid=new();begin(h,rid,a);clock[0]+=4;h.heartbeat("two",b);clock[0]+=2
            self.assertEqual(h.get("a",jid)["status"],"lost");self.assertEqual(h.get("a",jid)["attempts"],1)
            self.assertEqual(h.get("a",jid)["lost_attempts"],1);self.assertFalse(h.claim("two",b,"empty")["jobs"])
            status=h.rollout_status()["active"];self.assertFalse(status["old_clean_departure"]);self.assertTrue(status["old_session_revoked"])
            with self.assertRaises(BrokerError):h.finish("one",a,l["lease"],[{"id":jid,"status":"succeeded","result":[[6]]}],.1)
            h.recover_worker("one","explicit lab reconciliation",True,"admin")
            fresh=new();h.register("one",fresh,"demo-cpu-1")
            with self.assertRaises(BrokerError):complete(h,rid,fresh)
            self.assertTrue(h.rollout_status()["workers"][0]["drained"])
            self.assertFalse(complete(h,rid,fresh,unknown=True)["drained"])
            self.assertEqual(h.submit("a","matmul",P,"unknown"),jid)
        finally:h.close()
    def test_same_clock_consecutive_rollouts_and_durable_state(self):
        clock=[1000]
        with tempfile.TemporaryDirectory() as d:
            db=str(Path(d)/"state")
            h=Hub(db,tenants(),workers(),clock=lambda:clock[0]);a,b=enroll(h)
            rid=new();begin(h,rid,a);h.depart("one",a);fresh=new();h.register("one",fresh,"demo-cpu-1");complete(h,rid,fresh)
            rid2=new();begin(h,rid2,b,"two");h.close()
            h=Hub(db,tenants(),workers(),clock=lambda:clock[0])
            try:
                self.assertEqual(h.rollout_status()["active"]["rollout_id"],rid2)
                with self.assertRaises(BrokerError):h.maintenance("two",False,"bypass")
                h.depart("two",b);fresh=new();h.register("two",fresh,"demo-cpu-2");complete(h,rid2,fresh,"two")
            finally:h.close()
    def test_http_roles_and_no_raw_sessions(self):
        h=Hub(":memory:",tenants(),workers());a,b=enroll(h);secrets={"admin":"test-admin-012345678901","viewer":"test-viewer-012345678","tenant":"test-tenant-012345678"}
        r={"admin":("admin","admin"),"viewer":("viewer","viewer"),"tenant":("tenant","a")}
        s=create_server(h,{hashlib.sha256(secrets[k].encode()).digest():v for k,v in r.items()},"127.0.0.1",0)
        t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
        def call(path,role,body=None):
            q=urllib.request.Request(f"http://127.0.0.1:{s.server_port}"+path,data=json.dumps(body).encode() if body is not None else None,headers={"Authorization":"Bearer "+secrets[role],"Content-Type":"application/json"})
            try:
                with urllib.request.urlopen(q,timeout=5) as response:return response.status,json.load(response)
            except urllib.error.HTTPError as e:return e.code,json.load(e)
        try:
            code,v=call("/admin/rollout","viewer");self.assertEqual(code,200);self.assertNotIn(a,json.dumps(v))
            self.assertEqual(call("/admin/rollout","tenant")[0],403)
            body={"worker":"one","rollout_id":new(),"expected_session":session_digest(a),"minimum_remaining":1,"reason":"test"}
            self.assertEqual(call("/admin/rollout-begin","viewer",body)[0],403)
            self.assertEqual(call("/admin/rollout-begin","admin",body)[0],200)
            self.assertEqual(call("/admin/rollout-complete","admin",{"worker":"one","rollout_id":body["rollout_id"],"new_session":session_digest(a),"old_process_stopped":False,"accept_unknown_departure":False,"reason":"no"})[0],400)
        finally:s.shutdown();s.server_close();t.join();h.close()

@unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
class RealPGGuard(unittest.TestCase):
    def test_two_real_pg_hubs_concurrent_begin_only_one_winner(self):
        from concurrent.futures import ThreadPoolExecutor
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            a=Hub("",tenants(),workers(),pg_dsn=dsn);b=Hub("",tenants(),workers(),pg_dsn=dsn)
            try:
                x,y=enroll(a);ids=[new(),new()]
                def try_start(args):
                    h,r,s,w=args
                    try:begin(h,r,s,w);return r,w,s
                    except BrokerError:return None
                with ThreadPoolExecutor(2) as e:result=list(e.map(try_start,[(a,ids[0],x,"one"),(b,ids[1],y,"two")]))
                winner=[r for r in result if r]
                self.assertEqual(len(winner),1);rid,w,s=winner[0]
                self.assertEqual(b.rollout_status()["active"]["rollout_id"],rid)
                b.depart(w,s);fresh=new();a.register(w,fresh,"demo-cpu-1" if w=="one" else "demo-cpu-2")
                complete(b,rid,fresh,w);self.assertIsNone(a.rollout_status()["active"])
            finally:a.close();b.close()

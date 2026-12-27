import tempfile,os,uuid,threading,concurrent.futures,unittest
from hub import Hub,WorkerPolicy,Policy
from broker import BrokerError
from pgstore import PGStore,StorageUnavailable,translate,schema,Row
P={"op":"matmul","a":[[2]],"b":[[3]]}
def tenants():return {"a":Policy(1,32,10000000,100,("matmul",),120)}
def workers():return {"one":WorkerPolicy("n1","demo-cpu-1","matmul",10000000,1),"two":WorkerPolicy("n2","demo-cpu-2","matmul",10000000,1)}
class TestHA(unittest.TestCase):
    def test_two_replicas_no_duplicate_claim(self):
        with tempfile.TemporaryDirectory() as t:
            db=os.path.join(t,"state.db");a=Hub(db,tenants(),workers(),shared_sqlite_test=True);b=Hub(db,tenants(),workers(),shared_sqlite_test=True)
            try:
                x,y=str(uuid.uuid4()),str(uuid.uuid4());a.register("one",x,"demo-cpu-1");b.register("two",y,"demo-cpu-2")
                j1=a.submit("a","matmul",P,"1");j2=b.submit("a","matmul",P,"2")
                with concurrent.futures.ThreadPoolExecutor(2) as ex:
                    r1=ex.submit(a.claim,"one",x,"poll1");r2=ex.submit(b.claim,"two",y,"poll2")
                    l,r=r1.result(),r2.result()
                self.assertEqual({l["jobs"][0]["id"],r["jobs"][0]["id"]},{j1,j2})
                self.assertEqual(b.claim("one",x,"poll1"),l)
                left=l["jobs"][0]["id"];self.assertTrue(b.finish("one",x,l["lease"],[{"id":left,"status":"succeeded","result":6}],0)["accepted"])
                self.assertEqual(a.get("a",left)["status"],"succeeded")
                a.close();a=None
                right=r["jobs"][0]["id"];self.assertTrue(b.finish("two",y,r["lease"],[{"id":right,"status":"succeeded","result":6}],0)["accepted"])
                self.assertEqual(b.get("a",right)["status"],"succeeded")
            finally:
                if a:a.close()
                b.close()
    def test_policy_mismatch(self):
        with tempfile.TemporaryDirectory() as t:
            db=os.path.join(t,"state.db");h=Hub(db,tenants(),workers(),shared_sqlite_test=True,config_revision="a")
            try:
                with self.assertRaises(ValueError):Hub(db,tenants(),workers(),shared_sqlite_test=True,config_revision="b")
            finally:h.close()
    def test_safe_pure_retry_and_fence(self):
        clock=[1000];h=Hub(":memory:",tenants(),workers(),clock=lambda:clock[0],timeout=5,retry_pure_matmul=1)
        try:
            x,y=str(uuid.uuid4()),str(uuid.uuid4());h.register("one",x,"demo-cpu-1");h.register("two",y,"demo-cpu-2")
            j=h.submit("a","matmul",P,"key");l=h.claim("one",x,"1");clock[0]+=4;h.heartbeat("two",y);clock[0]+=2
            r=h.claim("two",y,"2");self.assertEqual(r["jobs"][0]["id"],j);self.assertNotEqual(r["lease"],l["lease"])
            with self.assertRaises(BrokerError):h.finish("one",x,l["lease"],[{"id":j,"status":"succeeded","result":100}],1)
            h.finish("two",y,r["lease"],[{"id":j,"status":"succeeded","result":6}],1)
            self.assertEqual(h.get("a",j)["result"],6);self.assertEqual(h.get("a",j)["attempts"],2);self.assertEqual(h.get("a",j)["lost_attempts"],1)
        finally:h.close()
    def test_nonpure_never_auto_replays(self):
        p={"a":Policy(1,10,1000000,100,("infer",))}
        w={"one":WorkerPolicy("n1","demo-cpu-1","infer",1000000,1)}
        clock=[1000];h=Hub(":memory:",p,w,estimators={"infer":lambda _:("p",1000,1)},clock=lambda:clock[0],retry_pure_matmul=2,timeout=5)
        try:
            x=str(uuid.uuid4());h.register("one",x,"demo-cpu-1");j=h.submit("a","infer",{},"key");h.claim("one",x,"1");clock[0]+=6;self.assertEqual(h.get("a",j)["status"],"lost")
        finally:h.close()
class FixtureInfo:
    encoding="utf-8"
    def parameter_status(self,name):return "UTF8"
class FakeConn:
    info=FixtureInfo()
    def __init__(self,fail_commit=False):
        self.seen=[];self.closed=False;self.fail=fail_commit
    def execute(self,sql,params=()):
        self.seen.append((sql,params))
        if sql=="COMMIT" and self.fail:raise RuntimeError("lost reply")
        return self
    def close(self):self.closed=True
class TestPG(unittest.TestCase):
    def test_pg_lock_and_sync_commit(self):
        c=FakeConn();p=PGStore("fake",connect=lambda *a,**kw:c)
        p.execute("BEGIN IMMEDIATE")
        self.assertTrue(any("pg_advisory_xact_lock" in q for q,_ in c.seen))
        self.assertIn(("SET LOCAL synchronous_commit='on'",()),c.seen)
        p.execute("COMMIT");self.assertTrue(c.closed)
    def test_ambiguous_commit_no_replay(self):
        c=FakeConn(True);p=PGStore("fake",connect=lambda *a,**kw:c);p.execute("BEGIN IMMEDIATE")
        with self.assertRaises(StorageUnavailable):p.execute("COMMIT")
        self.assertEqual(sum(q=="COMMIT" for q,_ in c.seen),1);self.assertFalse(p.in_transaction)
    def test_sql_translation_and_row(self):
        self.assertEqual(translate("SELECT ?; MAX(vt.value,excluded.value)"),"SELECT %s; GREATEST(vt.value,excluded.value)")
        self.assertIn("DOUBLE PRECISION",schema("timestamp REAL, bytes INTEGER"))
        r=Row(["a","b"],[1,2]);self.assertEqual(r[0],1);self.assertEqual(dict(r),{"a":1,"b":2})
if __name__=="__main__":unittest.main()

class TestDeployHA(unittest.TestCase):
    def test_three_replicas_db_quorum(self):
        import json
        from deploy.ha import ha_pool
        with open("cluster.example.json") as f:config=json.load(f)
        m=ha_pool("test","hub","worker",config,"tokens","dsn",True,"storage")
        d=next(x for x in m["items"] if x["kind"]=="Deployment" and x["metadata"]["name"]=="gf-hub")
        self.assertEqual(d["spec"]["replicas"],3)
        self.assertFalse(any(x["kind"]=="PersistentVolumeClaim" for x in m["items"]))
        self.assertIn("--postgres-env",d["spec"]["template"]["spec"]["containers"][0]["args"])
        pg=next(x for x in m["items"] if x["kind"]=="Cluster")
        self.assertEqual(pg["spec"]["postgresql"]["synchronous"],{"method":"any","number":1,"dataDurability":"required","failoverQuorum":True})

class TestHTTPFailover(unittest.TestCase):
    def test_poll_and_finish_through_second_gateway(self):
        import json,hashlib,urllib.request
        from gateway import create_server
        from worker import Client
        with tempfile.TemporaryDirectory() as d:
            db=os.path.join(d,"hub.db");a=Hub(db,tenants(),workers(),shared_sqlite_test=True);b=Hub(db,tenants(),workers(),shared_sqlite_test=True)
            key="worker-very-long-token";principals={hashlib.sha256(key.encode()).digest():("worker","one")}
            s1=create_server(a,principals,"127.0.0.1",0);s2=create_server(b,principals,"127.0.0.1",0)
            t1=threading.Thread(target=s1.serve_forever,daemon=True);t2=threading.Thread(target=s2.serve_forever,daemon=True);t1.start();t2.start()
            c1=Client(f"http://127.0.0.1:{s1.server_port}",key);c2=Client(f"http://127.0.0.1:{s2.server_port}",key);session=str(uuid.uuid4())
            stopped=False
            try:
                c1.post("/worker/register",{"session":session,"physical_id":"demo-cpu-1"})
                j=a.submit("a","matmul",P,"1");poll={"session":session,"poll_id":"same-poll"}
                lease=c1.post("/worker/claim",poll);s1.shutdown();s1.server_close();t1.join();stopped=True;a.close()
                self.assertEqual(c2.post("/worker/claim",poll),lease)
                receipt={"session":session,"lease":lease["lease"],"outcomes":[{"id":j,"status":"succeeded","result":6}],"elapsed":0.1}
                self.assertTrue(c2.post("/worker/finish",receipt)["accepted"])
                self.assertTrue(c2.post("/worker/finish",receipt)["duplicate"])
                self.assertEqual(b.get("a",j)["result"],6)
            finally:
                if not stopped:s1.shutdown();s1.server_close();t1.join();a.close()
                s2.shutdown();s2.server_close();t2.join();b.close()

@unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
class TestRealPostgres(unittest.TestCase):
    def test_isolated_schema_two_hubs(self):
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo
        dsn=os.environ["GPU_FABRIC_TEST_PG_DSN"];name="gf_test_"+uuid.uuid4().hex
        with psycopg.connect(dsn,autocommit=True) as con:con.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        # Isolated disposable test schema, never use a production DSN.
        target=make_conninfo(dsn,options=f"-c search_path={name}")
        a=b=None
        try:
            a=Hub("",tenants(),workers(),pg_dsn=target);b=Hub("",tenants(),workers(),pg_dsn=target)
            x,y=str(uuid.uuid4()),str(uuid.uuid4());a.register("one",x,"demo-cpu-1");b.register("two",y,"demo-cpu-2")
            j1=a.submit("a","matmul",P,"1");j2=b.submit("a","matmul",P,"2")
            with concurrent.futures.ThreadPoolExecutor(2) as ex:
                f1=ex.submit(a.claim,"one",x,"p1");f2=ex.submit(b.claim,"two",y,"p2");l,r=f1.result(),f2.result()
            self.assertEqual({l["jobs"][0]["id"],r["jobs"][0]["id"]},{j1,j2})
            j=l["jobs"][0]["id"];b.finish("one",x,l["lease"],[{"id":j,"status":"succeeded","result":6}],.1)
            self.assertEqual(a.get("a",j)["result"],6)
        finally:
            if a:a.close()
            if b:b.close()
            with psycopg.connect(dsn,autocommit=True) as con:con.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))

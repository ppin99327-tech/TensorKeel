"""Real isolated PostgreSQL integration; never point at a production DSN."""
import contextlib,os,tempfile,unittest,uuid
from pathlib import Path
from hub import Hub
from broker import BrokerError,CPUBackend
from storage import PosixStore
from test_ha import tenants,workers,P

@contextlib.contextmanager
def isolated(dsn):
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo
    name="gf_test_"+uuid.uuid4().hex
    with psycopg.connect(dsn,autocommit=True,connect_timeout=5) as con:con.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
    try:yield make_conninfo(dsn,options=f"-c search_path={name}")
    finally:
        with psycopg.connect(dsn,autocommit=True,connect_timeout=5) as con:con.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))

@unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
class RealPGExtended(unittest.TestCase):
    def test_cross_hub_result_storage_departure_metrics_and_restart(self):
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn,tempfile.TemporaryDirectory() as d:
            st=PosixStore(Path(d)/"objects")
            a=Hub("",tenants(),workers(),pg_dsn=dsn,blob_store=st,pg_reuse_seconds=30);b=Hub("",tenants(),workers(),pg_dsn=dsn,blob_store=st,pg_reuse_seconds=30)
            try:
                self.assertTrue(a.ready());old=str(uuid.uuid4());a.register("one",old,"demo-cpu-1")
                j=a.submit("a","matmul",P,"one");self.assertEqual(b.submit("a","matmul",P,"one"),j)
                lease=b.claim("one",old,"poll");self.assertEqual(a.claim("one",old,"poll"),lease)
                with self.assertRaises(BrokerError):a.depart("one",old)
                out=[{"id":j,"status":"succeeded","result":CPUBackend().batch([P])[0]}]
                self.assertFalse(a.finish("one",old,lease["lease"],out,0)["duplicate"])
                self.assertTrue(b.finish("one",old,lease["lease"],out,0)["duplicate"])
                self.assertEqual(b.get("a",j)["result"],[[6]])
                self.assertEqual(a.worker_completions()["completed"],{"one":1})
                self.assertTrue(b.record_monitor())
                self.assertTrue(a.monitor_history("__cluster__",1))
                self.assertIn("workers",a.summary());self.assertIn("gpu",a.metrics())
                self.assertEqual(b.depart("one",old),{"departed":True,"duplicate":False})
                new=str(uuid.uuid4());a.register("one",new,"demo-cpu-1")
                self.assertEqual(b.depart("one",old),{"departed":True,"duplicate":True})
                self.assertEqual(a.heartbeat("one",new)["state"],"ready")
                with self.assertRaises(BrokerError):b.register("one",old,"demo-cpu-1")
                self.assertTrue(b.depart("one",new)["departed"])
                a.close();a=None;b.close();b=None
                c=Hub("",tenants(),workers(),pg_dsn=dsn,blob_store=st,pg_reuse_seconds=30)
                try:
                    self.assertEqual(c.get("a",j)["result"],[[6]])
                    with self.assertRaises(BrokerError):c.register("one",old,"demo-cpu-1")
                    c.register("one",str(uuid.uuid4()),"demo-cpu-1")
                finally:c.close()
            finally:
                if a:a.close()
                if b:b.close()

    def test_real_postgres_http_admin_and_tenant_aggregates_exact_integers(self):
        # PostgreSQL SUM(BIGINT) yields Decimal; every public counter must
        # serialize as exact JSON integer, including the empty aggregate.
        import hashlib,json,threading,urllib.request
        from dataclasses import replace
        from gateway import create_server
        from hub import OrgPolicy
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            policies={k:replace(v,organization="org") for k,v in tenants().items()}
            h=Hub("",policies,workers(),pg_dsn=dsn,organizations={"org":OrgPolicy(100,100,100000000,10000)})
            keys={"admin":("admin","admin"),"tenant":("tenant","a")}
            tokens={k:"test-only-long-token-"+k for k in keys}
            s=create_server(h,{hashlib.sha256(tokens[k].encode()).digest():v for k,v in keys.items()},"127.0.0.1",0)
            th=threading.Thread(target=s.serve_forever,daemon=True);th.start()
            def request(path,token):
                req=urllib.request.Request(f"http://127.0.0.1:{s.server_port}"+path,headers={"Authorization":"Bearer "+tokens[token]})
                with urllib.request.urlopen(req,timeout=5) as r:return json.load(r)
            try:
                # Empty SQL SUM(COALESCE) must produce 0, never a Decimal.
                info=request("/admin/summary","admin")
                self.assertEqual(info["tenants"][0]["llm_usage"]["prompt_tokens"],0)
                self.assertIs(type(info["organizations"][0]["bytes"]),int)
                j=h.submit("a","matmul",P,"aggregate-regression")
                self.assertIs(type(request("/admin/summary","admin")["organizations"][0]["bytes"]),int)
                x=str(uuid.uuid4());h.register("one",x,"demo-cpu-1")
                b=h.claim("one",x,"poll");h.finish("one",x,b["lease"],[{"id":j,"status":"succeeded","result":[[6]]}],.1)
                # Inject an exact counter larger than IEEE-754's precise integer domain.
                # This is synthetic meter data, only in the disposable isolated schema.
                big=2**53+1
                with h.tx():
                    h.db.execute("INSERT INTO llm_stats VALUES(?,?,?,?,?,?,?,?,?)",("fixture","a","matmul","one",big,7,.1,.01,h._now()))
                usage=request("/v1/usage","tenant")
                self.assertEqual(usage["llm_usage"]["prompt_tokens"],big)
                self.assertIs(type(usage["llm_usage"]["prompt_tokens"]),int)
                self.assertIs(type(usage["today"][0]["units"]),int)
                self.assertIs(type(usage["today"][0]["unknown_attempts"]),int)
                self.assertIs(type(usage["completion_targets"]["met"]),int)
                self.assertEqual(request("/admin/summary","admin")["storage"]["inline_results"],1)
            finally:
                s.shutdown();s.server_close();th.join();h.close()

"""Local CPU HTTP acceptance and deterministic synthetic paired benchmarks."""
import json,threading,time,unittest
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from serving_engines import ServingRouter,RouterError,parse_queue
from benchmark_workload_routing import spec,METRICS,matrix
from unittest.mock import patch

class Engine:
    def __init__(self,kv=.1):
        self.kv=kv;self.running=0;self.waiting=0;self.health=True;self.posts=0;self.extra=""
        owner=self
        class H(BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def emit(self,data,code=200):
                self.send_response(code);self.send_header("Content-Type","text/plain" if self.path=="/metrics" else "application/json");self.send_header("Content-Length",str(len(data)));self.end_headers();self.wfile.write(data)
            def do_GET(self):
                if self.path=="/health":self.emit(b"{}",200 if owner.health else 503)
                elif self.path=="/v1/models":self.emit(b'{"data":[{"id":"synthetic"}]}')
                elif self.path=="/metrics":self.emit((f"fixture_running {owner.running}\nfixture_waiting {owner.waiting}\nfixture_kv {owner.kv}\n"+owner.extra).encode())
                else:self.emit(b"{}",404)
            def do_POST(self):
                body=json.loads(self.rfile.read(int(self.headers["Content-Length"])));owner.posts+=1
                self.emit(json.dumps({"model":body["model"],"choices":[{"text":"synthetic","finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}).encode())
        self.server=ThreadingHTTPServer(("127.0.0.1",0),H);self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    def config(self,id,domain,rate=1000,cap=10000):
        d=spec(id,domain,rate,cap);d["endpoint"]=f"http://127.0.0.1:{self.server.server_port}";return d
    def close(self):self.server.shutdown();self.server.server_close();self.thread.join()
def req(n=32):return {"model":"demo","operation":"completion","input":"x"*n,"max_tokens":16,"stream":False}
class Workload(unittest.TestCase):
    def engine(self,**kw):
        e=Engine(**kw);self.addCleanup(e.close);return e
    def test_actual_metrics_and_dispatch_no_fallback_to_high_kv(self):
        a=self.engine(kv=.84);b=self.engine(kv=.1)
        r=ServingRouter({"replicas":{"a":a.config("a","rack-a",10000),"b":b.config("b","rack-b",1000)}})
        self.assertTrue(all(s["healthy"] for s in r.refresh_health()))
        self.assertEqual(r.execute("t",req(512))["replica"],"b");self.assertEqual((a.posts,b.posts),(0,1))
        b.health=False;r.refresh_health()
        with self.assertRaises(RouterError) as e:r.reserve("t",req(512))
        self.assertEqual((e.exception.status,e.exception.dispatched),(429,False))
        self.assertEqual((a.posts,b.posts),(0,1))
    def test_local_work_headroom_released_and_sla_prefers_fast(self):
        a=self.engine(kv=0);b=self.engine(kv=0)
        r=ServingRouter({"replicas":{"a":a.config("a","rack-a",100,2000),"b":b.config("b","rack-b",1000,2000)},"tenant_sla_seconds":{"t":2}})
        r.refresh_health()
        l=r.reserve("t",req(1000));self.assertEqual(l.replica_id,"b");self.assertEqual(l.work_units,1016)
        other=r.reserve("t",req(1000));self.assertEqual(other.replica_id,"a")
        with self.assertRaises(RouterError):r.reserve("t",req(1000))
        r.release(l);r.release(l);self.assertEqual(r.stats["b"]["work_units"],0)
        third=r.reserve("t",req(1000));self.assertEqual(third.replica_id,"b");r.release(third);r.release(other)
    def test_fault_domain_tie_and_ambiguous_gauge(self):
        a,b,c=[self.engine(kv=0) for _ in range(3)]
        r=ServingRouter({"replicas":{"a":a.config("a","rack-1",100000),"b":b.config("b","rack-1",100000),"c":c.config("c","rack-2",100000)}});r.refresh_health()
        l=r.reserve("t",req());self.assertEqual(l.replica_id,"a")
        l2=r.reserve("t",req());self.assertEqual(l2.replica_id,"c");r.release(l);r.release(l2)
        c.extra="fixture_kv{other=\"1\"} .2\n";r.refresh_health();self.assertFalse(r.stats["c"]["healthy"])
        with self.assertRaises(RouterError):r.reserve("t",req(),allowed_replicas={"c"})
        self.assertEqual(c.posts,0)
    def test_no_mixed_guard_or_invalid_metric(self):
        x=spec("a","rack",100);y=spec("b","rack",100);y.pop("workload")
        with self.assertRaises(ValueError):ServingRouter({"replicas":{"a":x,"b":y}})
        for extra in ("","fixture_kv .1 1234\n","fixture_kv NaN\n","fixture_kv 1.2\n","fixture_kv .1\nfixture_kv garbage\n","fixture_kv .1\nfixture_kv .2\n"):
            with self.assertRaises(ValueError):parse_queue(("fixture_running 0\nfixture_waiting 0\n"+extra).encode(),METRICS,"fixture_kv")
    def test_stale_refresh_fails_closed(self):
        a=self.engine();r=ServingRouter({"replicas":{"a":a.config("a","rack")}});r.refresh_health();r.stats["a"]["checked"]-=1000;a.health=False
        with self.assertRaises(RouterError) as e:r.reserve("t",req())
        self.assertEqual(e.exception.status,503);self.assertEqual(a.posts,0)
    def test_dispatch_rechecks_guard_before_post(self):
        a=self.engine(kv=.1);r=ServingRouter({"replicas":{"a":a.config("a","rack",10000)}})
        r.refresh_health()
        lease=r.reserve("t",req(100))
        a.kv=.849;r.refresh_health()
        with self.assertRaises(RouterError) as err:r.invoke(lease)
        self.assertEqual((err.exception.status,err.exception.code,err.exception.dispatched),(429,"workload_admission_changed",False))
        r.release(lease);self.assertEqual(a.posts,0)
        a.kv=.1;r.refresh_health()
        lease=r.reserve("t",req(100))
        r.stats["a"]["checked"]-=1000
        with self.assertRaises(RouterError) as err:r.invoke(lease)
        self.assertEqual((err.exception.status,err.exception.code,err.exception.dispatched),(503,"workload_observation_unavailable",False))
        r.release(lease);self.assertEqual(a.posts,0)
        r.refresh_health()
        self.assertEqual(r.execute("t",req(100))["replica"],"a")
        self.assertEqual(a.posts,1)
    def test_predispatch_drift_releases_ledger_and_never_double_charges(self):
        from serving_plane import ServingPlane,PlaneError
        a=self.engine(kv=.1)
        config={"schema":"gf-serving-plane-v1","router":{"replicas":{"a":a.config("a","rack",10000)}},
                "model_limits":{"demo":{"context_tokens":2048,"max_output_tokens":32,"max_input_bytes":2048,"max_batch":1,"max_inflight":4}},
                "tenant_policies":{"t":{"models":["demo"],"daily_tokens":10000,"minute_requests":10,"max_inflight":2,"daily_requests":10}}}
        plane=ServingPlane(config,("t",));self.addCleanup(plane.close)
        plane.router.refresh_health()
        bind=plane.ledger.bind
        def drift(*args,**kwargs):
            result=bind(*args,**kwargs)
            a.kv=.849;plane.router.refresh_health()
            return result
        with patch.object(plane.ledger,"bind",side_effect=drift):
            with self.assertRaises(RouterError) as err:plane.invoke("t",req(100),"drift")
            self.assertFalse(err.exception.dispatched)
        rejected=plane.ledger.usage("t")["recent"][0]
        self.assertEqual((rejected["state"],rejected["charged"],a.posts),("rejected",0,0))
        self.assertEqual(plane.router.status()[0]["local_work_units"],0)
        a.kv=.1;plane.router.refresh_health()
        plane.invoke("t",req(100),"fresh")
        with self.assertRaises(PlaneError):plane.invoke("t",req(100),"fresh")
        self.assertEqual((a.posts,plane.ledger.metric_snapshot()["daily_charged_tokens"]),(1,3))
    def test_all_synthetic_outcomes_and_adverse_retained(self):
        out=matrix((32,96));self.assertFalse(out["gpu_used"]);pairs=out["pairs"];self.assertEqual(len(pairs),10)
        for pair in pairs:
            for r in (pair["fixed_count_same_guard"],pair["workload"]):
                self.assertEqual(r["estimated_headroom_violations"],0);self.assertEqual(r["unfinished"],0)
                self.assertGreaterEqual(r["modeled_busy_replica_fraction"],0)
                self.assertLessEqual(r["modeled_busy_replica_fraction"],1)
                self.assertLessEqual(r["modeled_active_slot_fraction"],1)
                self.assertEqual(r["slo_good_fraction_all_offers"],sum(v["good"] for v in r["counts"].values())/pair["offered"])
                self.assertEqual(r["modeled_dispatch_attempts"],sum(v["accepted"] for v in r["counts"].values()))
                self.assertEqual(r["modeled_retries"],0)
                self.assertFalse(r["charge_ledger_executed"])
                self.assertIsNone(r["actual_gpu_utilization"])
                self.assertIsNone(r["actual_cost"])
                if pair["scenario"]=="rack_failure" and pair["offered"]>32:self.assertGreaterEqual(r["modeled_fault_to_new_offer_completion_ticks"],1)
                else:self.assertIsNone(r["modeled_fault_to_new_offer_completion_ticks"])
                self.assertEqual(r["completed"]+sum(v["rejected"]+v["uncertain"] for v in r["counts"].values()),pair["offered"])
        mixed=next(p for p in pairs if p["scenario"]=="heterogeneous" and p["offered"]==96)
        self.assertGreater(mixed["workload"]["goodput_per_tick"],mixed["fixed_count_same_guard"]["goodput_per_tick"])
        adverse=next(p for p in pairs if p["scenario"]=="unexpected_slowdown" and p["offered"]==32)
        self.assertLess(adverse["workload"]["goodput_per_tick"],adverse["fixed_count_same_guard"]["goodput_per_tick"])
if __name__=="__main__":unittest.main()

"""Real PostgreSQL accounting contract over loopback HTTP.

Explicit disposable GPU_FABRIC_TEST_PG_DSN only. Run once against PG17 and
once against PG18. No GPU; Worker telemetry, pricing and engine output are
synthetic. No connection/schema failure is treated as a skip.
"""
import contextlib,hashlib,json,os,threading,types,unittest,uuid
from unittest.mock import patch
from hub import Hub,Policy,WorkerPolicy
from gateway import create_server
from test_api_contract import ROLES,TOKENS
import test_api_contract as contract
from test_pg_real_extended import isolated
from test_scale128 import sample
from test_serving_integration import ServingLab,chat
import resource_accounting as accounting

DSN=os.environ.get("GPU_FABRIC_TEST_PG_DSN")
PATH="/admin/resource-accounting"
P={"op":"matmul","a":[[2]],"b":[[3]]}
GPU1="GPU-00000000-0000-0000-0000-000000000001"
GPU2="GPU-00000000-0000-0000-0000-000000000002"

@unittest.skipUnless(DSN,"explicit disposable GPU_FABRIC_TEST_PG_DSN absent")
class RealPGResourceAccounting(unittest.TestCase):
    call=contract.Contract.call
    valid=contract.Contract.valid

    @contextlib.contextmanager
    def static_lab(self,dsn):
        tenants={t:Policy(1,50,1000000,10000,("matmul",),completion_target_seconds=120) for t in ("a","b")}
        workers={"cpu":WorkerPolicy("node","demo-cpu-1","matmul",1<<20,1),
                 "priced":WorkerPolicy("node1",GPU1,"matmul",1<<20,1,backend="cuda",rate_yuan_hour=3600),
                 "unpriced":WorkerPolicy("node2",GPU2,"matmul",1<<20,1,backend="cuda")}
        h=Hub("",tenants,workers,pg_dsn=dsn,timeout=60)
        try:
            self.s=create_server(h,{hashlib.sha256(TOKENS[k].encode()).digest():v for k,v in ROLES.items()},"127.0.0.1",0)
            th=threading.Thread(target=self.s.serve_forever,daemon=True);th.start()
            try:yield h
            finally:self.s.shutdown();self.s.server_close();th.join()
        finally:h.close()

    def complete(self,h,tenant,worker,session,idem,state="succeeded"):
        job=h.submit(tenant,"matmul",P,idem)
        self.assertEqual(h.submit(tenant,"matmul",P,idem),job)
        batch=h.claim(worker,session,idem)
        self.assertEqual([j["id"] for j in batch["jobs"]],[job])
        out=[{"id":job,"status":state,"result":[[6]]}]
        self.assertFalse(h.finish(worker,session,batch["lease"],out,0.01)["duplicate"])
        self.assertTrue(h.finish(worker,session,batch["lease"],out,0.01)["duplicate"])
        return h.get(tenant,job)

    def test_static_pg_http_empty_null_order_counts_coverage(self):
        with isolated(DSN) as dsn,self.static_lab(dsn) as h:
            panel=self.valid("GET",PATH,"admin")["static"]
            self.assertEqual(panel["database"],"postgresql")
            self.assertEqual(panel["rows"],[])
            self.assertEqual(panel["coverage"]["ledger_records"],0)
            self.assertTrue(panel["coverage"]["coverage_complete"])
            self.assertTrue(all(g["reported_util_pct"] is None for g in panel["gpu"]["observations"]))
            # Defensive empty-name path, even though valid Hub enrollment
            # requires >=1 Worker. Use the actual PG connection, not SQLite.
            with h.tx():
                empty=accounting.gpu_observations(types.SimpleNamespace(workers={},db=h.db,timeout=60),h._now())
            self.assertEqual(empty["configured_worker_count"],0)
            self.assertEqual(empty["observations"],[])
            self.assertTrue(empty["worker_scan_complete"])
            s={w:str(uuid.uuid4()) for w in h.workers}
            h.register("priced",s["priced"],GPU1,sample(GPU1))
            h.register("unpriced",s["unpriced"],GPU2,sample(GPU2))
            h.register("cpu",s["cpu"],"demo-cpu-1")
            valued=self.complete(h,"a","priced",s["priced"],"priced-a")
            self.complete(h,"a","cpu",s["cpu"],"cpu-a","failed")
            self.complete(h,"b","unpriced",s["unpriced"],"unpriced-b")
            h.submit("a","matmul",P,"queued-a")
            panel=self.valid("GET",PATH,"operator")["static"]
            keys=[(r["tenant"],r["profile"],r["worker"]) for r in panel["rows"]]
            self.assertEqual(keys,[("a","matmul",None),("a","matmul","cpu"),("a","matmul","priced"),("b","matmul","unpriced")])
            self.assertTrue(panel["coverage"]["coverage_complete"])
            self.assertEqual(panel["coverage"]["ledger_records"],4)
            self.assertEqual(panel["coverage"]["grouped_records"],4)
            for row in panel["rows"]:
                for key in ("jobs","requested_units","succeeded_jobs","failed_jobs","unpriced_settled_jobs","sla_terminal_jobs","sla_met_jobs"):
                    self.assertIs(type(row[key]),int,key)
            q={k:r for k,r in zip(keys,panel["rows"])}
            self.assertEqual(q["a","matmul","priced"]["estimated_known_cost_yuan"],valued["cost"])
            self.assertGreater(q["a","matmul","priced"]["estimated_known_cost_yuan"],0)
            self.assertEqual(q["a","matmul","priced"]["sla_terminal_attainment_fraction"],1)
            self.assertEqual(q["a","matmul","cpu"]["estimated_known_cost_yuan"],0)
            self.assertEqual(q["a","matmul","cpu"]["sla_terminal_attainment_fraction"],0)
            self.assertEqual(q["b","matmul","unpriced"]["unpriced_settled_jobs"],1)
            self.assertIsNone(q["b","matmul","unpriced"]["estimated_known_cost_yuan"])
            self.assertIsNone(q["a","matmul",None]["estimated_known_cost_yuan"])
            with patch.object(accounting,"MAX_GROUPS",1):
                panel=self.valid("GET",PATH,"admin")["static"]
            self.assertEqual(panel["rows"][0]["worker"],None)
            self.assertEqual(panel["coverage"]["ledger_records"],4)
            self.assertEqual(panel["coverage"]["grouped_records"],1)
            self.assertFalse(panel["coverage"]["coverage_complete"])
            self.assertEqual(self.call("GET",PATH,"a")[0],403)
            self.assertEqual(self.valid("GET","/v1/usage","a")["tenant"],"a")
            self.assertEqual(self.call("GET",PATH,"viewer")[0],403)

    def test_serving_pg_http_empty_unbound_order_counts_coverage(self):
        with isolated(DSN) as dsn,ServingLab(pg=dsn) as lab:
            panel=lab.request(PATH,token="admin")[1]["serving"]
            self.assertEqual(panel["database"],"postgresql")
            self.assertEqual(panel["rows"],[])
            self.assertEqual(panel["coverage"]["ledger_records"],0)
            self.assertTrue(panel["coverage"]["coverage_complete"])
            self.assertEqual(lab.request("/v1/chat/completions",chat(),idem="success")[0],200)
            self.assertEqual(lab.request("/v1/chat/completions",chat(),idem="success")[0],409)
            self.assertEqual(lab.request("/v1/embeddings",{"model":"embed-model","input":["x","y"]},token="b",idem="embed")[0],200)
            # Pending receipt has no assigned replica, unlike accepted engine requests.
            rid,_=lab.p.ledger.reserve("team-a","chat-model","chat","reserved-not-dispatched",16,
                         lab.p.policies["team-a"],lab.p.limits["chat-model"])
            lab.a.usage=False
            self.assertEqual(lab.request("/v1/chat/completions",chat(),idem="uncertain")[0],502)
            status,data=lab.request(PATH,token="admin");self.assertEqual(status,200,data)
            panel=data["serving"]
            keys=[(r["tenant"],r["model"],r["replica"]) for r in panel["rows"]]
            self.assertEqual(keys,[("team-a","chat-model",None),("team-a","chat-model","engine-a"),("team-b","embed-model","engine-b")])
            self.assertEqual(panel["coverage"]["ledger_records"],4)
            self.assertEqual(panel["coverage"]["grouped_records"],4)
            self.assertTrue(panel["coverage"]["coverage_complete"])
            for row in panel["rows"]:
                for key in ("requests","quota_charged_tokens","successful_input_tokens","successful_output_tokens","measured_token_requests","wall_samples"):
                    self.assertIs(type(row[key]),int,key)
                self.assertIsNone(row["estimated_known_cost_yuan"])
                self.assertIsNone(row["sla_terminal_attainment_fraction"])
                self.assertIsNone(row["historical_physical_gpu_id"])
            q={k:r for k,r in zip(keys,panel["rows"])}
            self.assertEqual(q["team-a","chat-model",None]["pending_requests"],1)
            self.assertEqual(q["team-a","chat-model","engine-a"]["succeeded_requests"],1)
            self.assertEqual(q["team-a","chat-model","engine-a"]["uncertain_requests"],1)
            self.assertEqual(q["team-b","embed-model","engine-b"]["measured_token_requests"],1)
            self.assertNotIn(rid,json.dumps(data))
            with patch.object(accounting,"MAX_GROUPS",1):cover=lab.request(PATH,token="admin")[1]["serving"]
            self.assertIsNone(cover["rows"][0]["replica"])
            self.assertEqual(cover["coverage"]["grouped_records"],1)
            self.assertFalse(cover["coverage"]["coverage_complete"])
            self.assertEqual(lab.request(PATH,token="a")[0],403)
            self.assertTrue(all(r["tenant"]=="team-a" for r in lab.request("/v1/serving/usage")[1]["aggregates"]))

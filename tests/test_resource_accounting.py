"""Actual HTTP/ledger fixtures; GPU telemetry/price and engine outputs synthetic."""
import hashlib,json,threading,unittest,uuid
from unittest.mock import patch
from hub import Hub,Policy,WorkerPolicy
from gateway import create_server
import test_api_contract as contract
from test_api_contract import ROLES,TOKENS
from test_scale128 import sample
from test_serving_integration import ServingLab,chat
import resource_accounting as accounting

P={"op":"matmul","a":[[2]],"b":[[3]]}
GPU1="GPU-00000000-0000-0000-0000-000000000001"
GPU2="GPU-00000000-0000-0000-0000-000000000002"
GPU3="GPU-00000000-0000-0000-0000-000000000003"
PATH="/admin/resource-accounting"

class StaticAccounting(unittest.TestCase):
    call=contract.Contract.call;valid=contract.Contract.valid
    def setUp(self):
        self.now=1000
        t={x:Policy(1,50,1000000,10000,("matmul",),completion_target_seconds=5) for x in ("a","b")}
        w={"cpu":WorkerPolicy("n","demo-cpu-1","matmul",1<<20,1),
           "priced":WorkerPolicy("n1",GPU1,"matmul",1<<20,1,backend="cuda",rate_yuan_hour=3600),
           "unpriced":WorkerPolicy("n2","auto","matmul",1<<20,1,backend="cuda",allowed_uuids=(GPU2,GPU3))}
        self.h=Hub(":memory:",t,w,clock=lambda:self.now,timeout=30,retry_pure_matmul=1)
        self.s=create_server(self.h,{hashlib.sha256(TOKENS[k].encode()).digest():v for k,v in ROLES.items()},"127.0.0.1",0)
        self.t=threading.Thread(target=self.s.serve_forever,daemon=True);self.t.start()
        self.sessions={k:str(uuid.uuid4()) for k in w}
        for k,v in w.items():
            uid=v.physical_id if k!="unpriced" else GPU2
            self.h.register(k,self.sessions[k],uid,sample(uid) if k!="cpu" else None)
    def tearDown(self):
        self.s.shutdown();self.s.server_close();self.t.join();self.h.close()
    def step(self,t,w,idem,seconds=2,status="succeeded"):
        jid=self.h.submit(t,"matmul",P,idem)
        self.assertEqual(self.h.submit(t,"matmul",P,idem),jid)
        b=self.h.claim(w,self.sessions[w],idem)
        self.assertEqual([j["id"] for j in b["jobs"]],[jid])
        self.now+=seconds
        results=[{"id":jid,"status":status,"result":[[6]]}]
        self.assertFalse(self.h.finish(w,self.sessions[w],b["lease"],results,seconds)["duplicate"])
        self.assertTrue(self.h.finish(w,self.sessions[w],b["lease"],results,seconds)["duplicate"])
        return jid
    def test_actual_http_bounded_cost_sla_current_telemetry(self):
        a=self.step("a","priced","paid-fixture",2)
        self.step("b","unpriced","no-price",6)
        self.step("a","cpu","cpu-zero",1,status="failed")
        pending=self.h.submit("a","matmul",P,"still-pending")
        self.now+=6
        data=self.valid("GET",PATH,"admin")
        self.assertEqual(data,self.valid("GET",PATH,"operator"))
        self.assertFalse(data["hardware_verified"]);self.assertFalse(data["physical_gpu_cost_available"])
        self.assertIsNone(data["actual_savings_yuan"]);self.assertEqual(data["actions_executed"],0)
        self.assertFalse(data["serving"]["enabled"])
        panel=data["static"];self.assertTrue(panel["coverage"]["coverage_complete"])
        self.assertEqual(panel["coverage"]["ledger_records"],4)
        groups={(x["tenant"],x["worker"]):x for x in panel["rows"]}
        self.assertEqual(groups["a","priced"]["estimated_known_cost_yuan"],2)
        self.assertEqual(groups["a","priced"]["sla_terminal_attainment_fraction"],1)
        self.assertEqual(groups["b","unpriced"]["unpriced_settled_jobs"],1)
        self.assertIsNone(groups["b","unpriced"]["estimated_known_cost_yuan"])
        self.assertEqual(groups["b","unpriced"]["sla_terminal_attainment_fraction"],0)
        self.assertEqual(groups["a","cpu"]["estimated_known_cost_yuan"],0)
        self.assertEqual(groups["a","cpu"]["failed_jobs"],1)
        self.assertEqual(groups["a",None]["sla_overdue_open_jobs"],1)
        self.assertIsNone(groups["a",None]["estimated_known_cost_yuan"])
        g={r["worker"]:r for r in panel["gpu"]["observations"]}
        self.assertEqual(g["priced"]["current_reported_physical_id"],GPU1)
        self.assertEqual(g["priced"]["reported_util_pct"],5)
        self.assertIsNone(g["priced"]["historical_estimated_cost_yuan"])
        self.assertNotIn("cpu",g)
        for secret in (a,pending,*self.sessions.values(),"paid-fixture"):
            self.assertNotIn(secret,json.dumps(data))
        for role in ("a","b","read","submit","viewer","worker","metrics"):
            self.assertEqual(self.call("GET",PATH,role)[0],403)
        self.assertEqual(self.call("GET",PATH,None)[0],401)
        self.assertEqual(self.valid("GET","/v1/usage","a")["tenant"],"a")
        self.assertNotIn(GPU2,json.dumps(self.valid("GET","/v1/usage","a")))
        self.h.depart("unpriced",self.sessions["unpriced"])
        self.sessions["unpriced"]=str(uuid.uuid4())
        self.h.register("unpriced",self.sessions["unpriced"],GPU3,sample(GPU3))
        d=self.valid("GET",PATH,"admin")["static"]
        g={r["worker"]:r for r in d["gpu"]["observations"]}
        self.assertEqual(g["unpriced"]["current_reported_physical_id"],GPU3)
        self.assertIsNone(g["unpriced"]["historical_estimated_cost_yuan"])
        self.assertEqual(panel["rows"],d["rows"])
        self.now+=31
        g={r["worker"]:r for r in self.valid("GET",PATH,"admin")["static"]["gpu"]["observations"]}
        self.assertFalse(g["unpriced"]["telemetry_fresh"])
        self.assertIsNone(g["unpriced"]["reported_util_pct"])
    def test_retry_and_truncated_coverage_not_fake_complete(self):
        j=self.h.submit("a","matmul",P,"retry-me")
        b=self.h.claim("priced",self.sessions["priced"],"before-fault")
        self.assertEqual(b["jobs"][0]["id"],j)
        self.now+=31;self.h.summary()
        self.sessions["cpu"]=str(uuid.uuid4());self.h.register("cpu",self.sessions["cpu"],"demo-cpu-1")
        b=self.h.claim("cpu",self.sessions["cpu"],"retry")
        self.assertEqual(b["jobs"][0]["id"],j)
        self.now+=1;self.h.finish("cpu",self.sessions["cpu"],b["lease"],[{"id":j,"status":"succeeded","result":[[6]]}],1)
        self.h.submit("b","matmul",P,"queued-b")
        d=self.valid("GET",PATH,"admin")["static"]
        row=next(r for r in d["rows"] if r["tenant"]=="a")
        self.assertEqual(row["unattributed_lost_attempts"],1)
        self.assertEqual(row["worker"],"cpu")
        self.assertEqual(row["estimated_known_cost_yuan"],0)
        self.assertFalse(d["cost_accounting_complete"])
        with patch.object(accounting,"MAX_GROUPS",1):
            cover=self.valid("GET",PATH,"admin")["static"]["coverage"]
            self.assertEqual(cover["ledger_records"],2)
            self.assertEqual(cover["grouped_records"],1)
            self.assertFalse(cover["coverage_complete"])
    def test_nonfinite_aggregate_refused(self):
        for v in (float("nan"),float("inf"),-1):
            with self.assertRaises(ValueError):accounting.finite(v)
        with patch.object(accounting,"finite",side_effect=ValueError("private DB detail")):
            status,body,_=self.call("GET",PATH,"admin")
            self.assertEqual(status,503);self.assertNotIn(b"private DB detail",body)

class ServingAccounting(unittest.TestCase):
    def test_actual_fixture_gateway_receipts_scoping_and_unknown_cost(self):
        with ServingLab() as l:
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="one")[0],200)
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="one")[0],409)
            self.assertEqual(l.request("/v1/embeddings",{"model":"embed-model","input":["x","y"]},token="b",idem="embed")[0],200)
            l.a.usage=False
            self.assertEqual(l.request("/v1/chat/completions",chat(),idem="ambiguous")[0],502)
            s,d=l.request(PATH,token="admin");self.assertEqual(s,200,d)
            q=d["serving"];self.assertTrue(q["enabled"]);self.assertEqual(q["coverage"]["ledger_records"],3)
            self.assertEqual(d["static"]["coverage"]["ledger_records"],0)
            self.assertEqual(sum(r["requests"] for r in q["rows"]),3)
            rows={(x["tenant"],x["model"],x["replica"]):x for x in q["rows"]}
            self.assertEqual(rows["team-a","chat-model","engine-a"]["succeeded_requests"],1)
            self.assertEqual(rows["team-a","chat-model","engine-a"]["uncertain_requests"],1)
            self.assertEqual(rows["team-b","embed-model","engine-b"]["measured_token_requests"],1)
            for row in rows.values():
                self.assertIsNone(row["estimated_known_cost_yuan"])
                self.assertIsNone(row["historical_physical_gpu_id"])
                self.assertIsNone(row["sla_terminal_attainment_fraction"])
            self.assertNotIn("private-fixture-prompt",json.dumps(d))
            self.assertNotIn("fixture-credential",json.dumps(d))
            for role in ("a","b","readonly","submit","worker","viewer"):
                self.assertEqual(l.request(PATH,token=role)[0],403)
            self.assertTrue(all(r["tenant"]=="team-a" for r in l.request("/v1/serving/usage")[1]["aggregates"]))
            with patch.object(accounting,"MAX_GROUPS",1):
                cover=l.request(PATH,token="admin")[1]["serving"]["coverage"]
                self.assertEqual(cover["ledger_records"],3)
                self.assertFalse(cover["coverage_complete"])
            ambiguous=next(x for x in l.request("/v1/serving/usage")[1]["recent"] if x["state"]=="uncertain")
            self.assertEqual(l.request("/admin/serving/reconcile",{"id":ambiguous["id"],"confirmed":True,"reason":"fixture stopped"},token="admin")[0],200)
            q=l.request(PATH,token="admin")[1]["serving"]
            self.assertEqual(sum(x["reconciled_requests"] for x in q["rows"]),1)
            self.assertIsNone(q["rows"][0]["estimated_known_cost_yuan"])

import time
import unittest
from ops_capacity import overview,forecast
import test_api_contract as contract

NOW=1800000000
def history(n=15):
    return [{"node":"__cluster__","ts":NOW-60*(n-i-1),"slots":2,"online":2,"available":0,"queued":i} for i in range(n)]
def worker(i,state="ready",cap=1):
    return {"id":str(i),"node":"n"+str(i),"backend":"cuda","profile":"llm","state":state,"capacity_bytes":cap,"drained":False}
class ForecastTests(unittest.TestCase):
    def test_stable_trend_and_fails_closed(self):
        out=forecast(history(),2,now=NOW)
        self.assertEqual((out["queue_15m"],out["queue_60m"]),(29,74))
        for r in (history(5),history()[:-4],[{**x,"online":1} for x in history()],history()[:5]+history()[9:]):
            self.assertIsNone(forecast(r,2,now=NOW)["queue_15m"])
    def test_read_only_reports_priority_and_no_hardware_claim(self):
        s={"workers":[worker(1),worker(2,"offline",0)],"queues":[{"profile":"embed","queued":3,"oldest_wait_s":8}]}
        o=overview(s,history(),now=NOW)
        self.assertEqual(o["online_workers"],1)
        self.assertEqual(o["worst_single_node_model_remaining_online_workers"],0)
        self.assertEqual(o["priorities"][1]["code"],"queue_without_available_worker")
        self.assertFalse(o["physical_failure_domains_verified"])
        self.assertIsNone(o["queue_forecast"]["queue_15m"])
        self.assertEqual(o["actions_executed"],0)
    def test_current_queue_must_match_sample(self):
        s={"workers":[worker(1),worker(2)],"queues":[{"profile":"llm","queued":14,"oldest_wait_s":3}]}
        self.assertEqual(overview(s,history(),now=NOW)["queue_forecast"]["queue_15m"],29)
        s["queues"][0]["queued"]=15
        self.assertEqual(overview(s,history(),now=NOW)["queue_forecast"]["reason"],"current_state_changed")
# reuse HTTP fixture methods without re-running inherited tests
class OpsHTTP(unittest.TestCase):
    setUp=contract.Contract.setUp;tearDown=contract.Contract.tearDown;call=contract.Contract.call;valid=contract.Contract.valid
    def test_actual_gateway_role_control(self):
        v=self.valid("GET","/admin/ops-overview","viewer")
        self.assertEqual(v["configured_workers"],1)
        self.assertEqual(v["cpu_workers"],1)
        self.assertIsNone(v["queue_forecast"]["queue_15m"])
        self.assertEqual(self.call("GET","/admin/ops-overview","a")[0],403)
        self.assertEqual(self.call("GET","/admin/ops-overview")[0],401)

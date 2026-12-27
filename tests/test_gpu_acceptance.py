import unittest
from gpu_acceptance import inventory_gate,compare_completions,accept
UID="GPU-12345678-1234-1234-1234-123456789abc"
# Synthetic unit fixture; does NOT attest actual hardware.
def fixture():
    i={"nodes":[{"node":"n","observed":[{"uuid":UID,"model":"NVIDIA A100","mig":"Disabled","total_mib":40960}]}]}
    s={"workers":[{"physical_id":UID,"node":"n","id":"w","backend":"cuda","profile":"matmul","state":"ready","capacity_bytes":1000,"telemetry_age_s":1,"telemetry":{"uuid":UID,"driver":"123.45","mig":"Disabled","model":"NVIDIA A100","total_mib":40960}}]}
    return i,s
class Acceptance(unittest.TestCase):
    def test_inventory_crosscheck_reject_simulated_stale_mismatch(self):
        i,s=fixture();self.assertTrue(inventory_gate(s,i,1)["eligible"])
        with self.assertRaises(ValueError):inventory_gate(s,{**i,"simulation_only":True},1)
        for k,v in (("driver","simulated"),("total_mib",1),("uuid","wrong")):
            i,s=fixture();s["workers"][0]["telemetry"][k]=v
            self.assertFalse(inventory_gate(s,i,1)["eligible"])
        i,s=fixture();s["workers"][0]["telemetry_age_s"]=16
        self.assertFalse(inventory_gate(s,i,1)["eligible"])
    def test_coverage_not_inferred_from_aggregate_completion(self):
        before={"day":1,"completed":{"a":1,"b":0}}
        after={"day":1,"completed":{"a":5,"b":0}}
        r=compare_completions(before,after,["a","b"],4)
        self.assertTrue(r["delta_matches_jobs"]);self.assertFalse(r["all_workers_completed"])
        after["completed"]["b"]=1
        self.assertFalse(compare_completions(before,after,["a","b"],4)["delta_matches_jobs"])
        with self.assertRaises(ValueError):compare_completions(before,{**after,"day":2},["a","b"],4)
    def test_invalid_age_capacity_and_mig_never_admitted(self):
        for val in (float("nan"), float("inf"), -1, True):
            i,s=fixture();s["workers"][0]["telemetry_age_s"]=val
            self.assertFalse(inventory_gate(s,i,1)["eligible"])
        for val in (True, -1, "1024"):
            i,s=fixture();s["workers"][0]["capacity_bytes"]=val
            self.assertFalse(inventory_gate(s,i,1)["eligible"])
        i,s=fixture();s["workers"][0]["telemetry"]["mig"]="Enabled"
        self.assertFalse(inventory_gate(s,i,1)["eligible"])
        i,s=fixture();del s["workers"][0]["telemetry"]["mig"]
        self.assertFalse(inventory_gate(s,i,1)["eligible"])

    def test_duplicate_worker_id_and_disappearing_counter(self):
        import copy
        i,s=fixture()
        uid2="GPU-12345678-1234-1234-1234-123456789abd"
        dev=copy.deepcopy(i["nodes"][0]["observed"][0]);dev["uuid"]=uid2;i["nodes"][0]["observed"].append(dev)
        w=copy.deepcopy(s["workers"][0]);w["physical_id"]=uid2;w["telemetry"]["uuid"]=uid2;s["workers"].append(w)
        self.assertFalse(inventory_gate(s,i,2)["eligible"])
        b={"day":"d","completed":{"a":0,"b":1}}
        a={"day":"d","completed":{"a":1}}
        self.assertFalse(compare_completions(b,a,["a"],1)["delta_matches_jobs"])
        with self.assertRaises(ValueError):compare_completions(b,a,["a","a"],2)
        with self.assertRaises(ValueError):compare_completions(b,{"day":"d","completed":{"a":True}},["a"],1)

    def test_default_read_only(self):
        i,s=fixture()
        class Client:
            def call(self,path,*args):
                if path!="/admin/summary":raise AssertionError("unexpected write")
                return s
        self.assertEqual(accept(Client(),i,1,"fixture")["execution"],"not_requested")

import unittest,uuid,json
from kv import parse_metrics
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError
from deploy.ha import ha_pool
A="GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
B="GPU-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
def gpu(u):return dict(uuid=u,model="simulated",driver="fixture",mig="Disabled",total_mib=1024,free_mib=800,temperature_c=50,util_pct=10)
class KV(unittest.TestCase):
    def test_real_format_metrics_synthetic_fixture(self):
        m=parse_metrics('# TYPE vllm:kv_cache_usage_perc gauge\nvllm:kv_cache_usage_perc{model_name="a"} 0.41\nvllm:kv_cache_usage_perc{model_name="a",engine="1"} 0.7\nvllm:external_prefix_cache_hits_total{model_name="a"} 12\nvllm:external_prefix_cache_queries{model_name="a"} 30\n')
        self.assertEqual(m["used_fraction"],.7);self.assertEqual(m["external_hits"],12);self.assertEqual(m["external_queries"],30)
        with self.assertRaises(BrokerError):parse_metrics("vllm:kv_cache_usage_perc 1.5")
    def test_cache_gate_and_trust_domain(self):
        t={"a":Policy(1,10,1000000,100,("llm",),trust_domain="a"),"b":Policy(1,10,1000000,100,("llm",),trust_domain="b")}
        w={"a":WorkerPolicy("n1",A,"llm",1000000,1,backend="vllm",trust_domain="a",max_kv_utilization=.9),"b":WorkerPolicy("n2",B,"llm",1000000,1,backend="vllm",trust_domain="b",max_kv_utilization=.9)}
        h=Hub(":memory:",t,w,estimators={"llm":lambda p:("x",100,1)})
        try:
            x,y=str(uuid.uuid4()),str(uuid.uuid4());h.register("a",x,A,gpu(A),{"used_fraction":.95});h.register("b",y,B,gpu(B),{"used_fraction":.1})
            j=h.submit("a","llm",{},"a");self.assertFalse(h.claim("a",x,"1")["jobs"]);self.assertFalse(h.claim("b",y,"1")["jobs"])
            h.heartbeat("a",x,gpu(A),None);self.assertEqual(h.summary()["workers"][0]["block_reason"],"KV telemetry unavailable")
            h.heartbeat("a",x,gpu(A),{"used_fraction":.2,"external_hits":3})
            self.assertEqual(h.claim("a",x,"2")["jobs"][0]["id"],j)
            self.assertEqual(h.summary()["workers"][0]["kv_cache"]["external_hits"],3)
        finally:h.close()
    def test_model_and_result_claims_preserved_in_ha(self):
        c={"admin_token_env":"ADMIN","tenants":{"a":{"token_env":"T","weight":1,"max_pending":10,"max_bytes":1000000,"daily_units":100,"profiles":["llm"]}},"workers":{"one":{"token_env":"W","node":"n","physical_id":A,"profile":"llm","batch_bytes":1000000,"batch_size":1,"backend":"vllm"}},"inference_profiles":{"llm":{"model":"/models/llm","tokenizer_path":"/models/llm","max_context":128,"kv_bytes_per_token":1024,"model_claim":"model-rwx","model_mount_path":"/models"}},"result_storage":{"kind":"posix","root":"/results","claim":"results-rwx","identity":"site"}}
        objs=ha_pool("ns","hub","worker",c,"tokens","pg")["items"]
        hub=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
        w=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-one")
        hv=hub["spec"]["template"]["spec"]["volumes"];self.assertIn("results-rwx",[v.get("persistentVolumeClaim",{}).get("claimName") for v in hv]);self.assertIn("model-rwx",[v.get("persistentVolumeClaim",{}).get("claimName") for v in hv])
        worker=w["spec"]["template"]["spec"]["containers"][0];self.assertIn("/app/supervise_vllm.py",worker["command"]);self.assertEqual(worker["resources"]["limits"]["nvidia.com/gpu"],1);self.assertTrue(worker["volumeMounts"][0]["readOnly"])
if __name__=="__main__":unittest.main()

import unittest,uuid
from hub import Hub,Policy,WorkerPolicy
from perf import estimate,choose,MAX_AGE
P={"op":"matmul","a":[[2]],"b":[[3]]}
A="GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
B="GPU-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
def sample(u,model):return dict(uuid=u,model=model,driver="synthetic-test-only",mig="Disabled",total_mib=81920,free_mib=80000,temperature_c=60,util_pct=12)
class Performance(unittest.TestCase):
    def setUp(self):
        self.clock=[1000]
        tenants={"cal":Policy(1,50,10**8,10000,("matmul",)),"economic":Policy(1,50,10**8,10000,("matmul",),routing_mode="cost_sla",completion_target_seconds=30),"urgent":Policy(1,50,10**8,10000,("matmul",),routing_mode="cost_sla",completion_target_seconds=2)}
        workers={"cheap":WorkerPolicy("n1",A,"matmul",64*1024**2,4,rate_yuan_hour=2,backend="cuda",engine_revision="synthetic-locked"),"fast":WorkerPolicy("n2",B,"matmul",64*1024**2,4,rate_yuan_hour=20,backend="cuda",engine_revision="synthetic-locked")}
        self.h=Hub(":memory:",tenants,workers,clock=lambda:self.clock[0]);self.sessions={k:str(uuid.uuid4()) for k in workers}
        self.telemetry={"cheap":sample(A,"GPU-cheap-fixture"),"fast":sample(B,"GPU-fast-fixture")}
        for k,u in (("cheap",A),("fast",B)):self.h.register(k,self.sessions[k],u,self.telemetry[k])
    def tearDown(self):self.h.close()
    def train(self):
        for k,sec in (("cheap",4),("fast",1)):
            for i in range(5):
                self.h.submit("cal","matmul",P,k+str(i));b=self.h.claim(k,self.sessions[k],k+str(i))
                self.assertEqual(len(b["jobs"]),1)
                self.clock[0]+=sec
                out=[{"id":b["jobs"][0]["id"],"status":"succeeded","result":6}]
                self.h.finish(k,self.sessions[k],b["lease"],out,sec)
                self.h.finish(k,self.sessions[k],b["lease"],out,sec) # duplicate not double sampled
                for w in self.sessions:self.h.heartbeat(w,self.sessions[w],self.telemetry[w])
    def test_cost_then_deadline_selection(self):
        self.train()
        prof=self.h.performance();self.assertEqual(len(prof),2);self.assertEqual(sum(p["samples"] for p in prof),10)
        j=self.h.submit("economic","matmul",P,"loose")
        self.assertFalse(self.h.claim("fast",self.sessions["fast"],"loose-fast")["jobs"])
        b=self.h.claim("cheap",self.sessions["cheap"],"loose-cheap")
        self.assertEqual(b["jobs"][0]["id"],j);d=self.h.decisions()[0];self.assertEqual(d["reason"],"cost_within_target");self.assertEqual(d["predicted_p90"],4)
        self.clock[0]+=4;self.h.finish("cheap",self.sessions["cheap"],b["lease"],[{"id":j,"status":"succeeded","result":6}],4)
        self.assertTrue(self.h.get("economic",j)["completion_target_met"])
        u=self.h.submit("urgent","matmul",P,"tight")
        self.assertFalse(self.h.claim("cheap",self.sessions["cheap"],"tight-cheap")["jobs"])
        b=self.h.claim("fast",self.sessions["fast"],"tight-fast");self.assertEqual(b["jobs"][0]["id"],u)
        self.clock[0]+=1;self.h.finish("fast",self.sessions["fast"],b["lease"],[{"id":u,"status":"succeeded","result":6}],1)
        self.assertTrue(self.h.get("urgent",u)["completion_target_met"])
    def test_bounded_fallback_when_recommended_worker_does_not_poll(self):
        self.train();j=self.h.submit("economic","matmul",P,"loose")
        self.assertFalse(self.h.claim("fast",self.sessions["fast"],"wait")["jobs"])
        self.clock[0]+=3
        b=self.h.claim("fast",self.sessions["fast"],"fallback");self.assertEqual(b["jobs"][0]["id"],j)
        self.assertEqual(self.h.decisions()[0]["reason"],"bounded_fallback")
    def test_cold_start_no_fake_prediction(self):
        j=self.h.submit("economic","matmul",P,"cold")
        b=self.h.claim("cheap",self.sessions["cheap"],"cold");self.assertEqual(b["jobs"][0]["id"],j)
        d=self.h.decisions()[0];self.assertEqual(d["reason"],"cold_or_uncalibrated");self.assertIsNone(d["predicted_cost"])
        self.clock[0]+=1
        self.h.finish("cheap",self.sessions["cheap"],b["lease"],[{"id":j,"status":"failed"}],1)
        self.assertFalse(self.h.performance());self.assertFalse(self.h.get("economic",j)["completion_target_met"])
    def test_stale_profiles_invisible(self):
        self.train();self.clock[0]+=MAX_AGE+1;self.assertFalse(self.h.performance())
    def test_price_unknown_not_free(self):
        self.assertIsNone(estimate([1]*4,2))
        cheap=estimate([4]*5,2);fast=estimate([1]*5,20);unpriced=estimate([.1]*5,0)
        self.assertIsNone(unpriced["cost_yuan"])
        self.assertEqual(choose({"cheap":cheap,"fast":fast,"unknown":unpriced},10)[0],"cheap")
        self.assertEqual(choose({"cheap":cheap,"fast":fast},2)[0],"fast")
        self.assertEqual(choose({"cheap":cheap,"fast":fast},.5),("fast","fastest_target_at_risk"))
class Planner(unittest.TestCase):
    def test_replay_exposes_idle_and_unpriced_and_respects_sla(self):
        from planner import replay
        d=[{"class":"cheap","count":2,"hourly_rate":2,"samples":{"x":[4]*5}},{"class":"fast","count":2,"hourly_rate":20,"samples":{"x":[1]*5}}]
        trace=[{"arrival_s":0,"target_s":30,"shape":"x"},{"arrival_s":10,"target_s":2,"shape":"x"}]
        baseline=replay(d,trace,"fastest");optimized=replay(d,trace,"cost_sla")
        self.assertEqual(optimized["target_met"],2)
        self.assertLess(optimized["estimated_attributed_busy_cost_yuan"],baseline["estimated_attributed_busy_cost_yuan"])
        self.assertEqual(optimized["job_assignment"],{"cheap":1,"fast":1})
        self.assertIsNotNone(optimized["estimated_full_fleet_cost_yuan"])
        d[0]["hourly_rate"]=0
        self.assertIsNone(replay(d,trace,"cost_sla")["estimated_full_fleet_cost_yuan"])
if __name__=="__main__":unittest.main()

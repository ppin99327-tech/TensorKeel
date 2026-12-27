import unittest,time
from serving_autoscale import recommend
from serving_lifecycle import new_state
from test_serving_lifecycle import fixture
class AutoScale(unittest.TestCase):
    def test_high_queue_increases_one_and_does_not_execute(self):
        n=time.time();state=new_state(fixture(4,2));p=dict(min_replicas=1,max_replicas=4,queue_high=8,queue_low=0,consecutive=3,cooldown_s=60,last_scale_at=n-90)
        data=[dict(observed_at=n-x,generation=1,healthy=2,running=2,waiting=10) for x in (30,20,10)]
        r=recommend(state,data,p,n);self.assertEqual(r["recommended"],3);self.assertFalse(r["automatic_apply"]);self.assertEqual(r["plan"]["desired_replicas"],3)
        p["last_scale_at"]=n-10;self.assertEqual(recommend(state,data,p,n)["reason"],"cooldown")
    def test_stale_and_unhealthy_refuse_and_idle_down(self):
        n=time.time();state=new_state(fixture(4,2));p=dict(min_replicas=1,max_replicas=4,queue_high=8,queue_low=0,consecutive=3,cooldown_s=60,last_scale_at=n-90)
        data=[dict(observed_at=n-x,generation=1,healthy=2,running=0,waiting=0) for x in (30,20,10)]
        self.assertEqual(recommend(state,data,p,n)["recommended"],1)
        data[0]["generation"]=2;self.assertEqual(recommend(state,data,p,n)["recommended"],2)
        data[0]["generation"]=1;data[0]["healthy"]=1;self.assertEqual(recommend(state,data,p,n)["recommended"],2)

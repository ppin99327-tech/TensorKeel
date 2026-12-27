import unittest,uuid,time,threading,tempfile,os,concurrent.futures
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError
P={"op":"matmul","a":[[2]],"b":[[3]]}
def tenants():return {"a":Policy(1,30,10**9,10000,("matmul",),max_running=1,result_retention_seconds=2),"b":Policy(1,30,10**9,10000,("matmul",),max_running=8)}
def workers():return {str(i):WorkerPolicy("node"+str(i),"demo-cpu-"+str(i),"matmul",8*1024**2,4) for i in range(2)}
def reg(h,w):
    s=str(uuid.uuid4());h.register(w,s,"demo-cpu-"+w);return s
def finish(h,w,s,l):
    h.finish(w,s,l["lease"],[{"id":j["id"],"status":"succeeded","result":6} for j in l["jobs"]],0)
class Governance(unittest.TestCase):
    def test_cross_replica_concurrent_limit_and_release(self):
        with tempfile.TemporaryDirectory() as d:
            path=os.path.join(d,"db")
            a=Hub(path,tenants(),workers(),shared_sqlite_test=True);b=Hub(path,tenants(),workers(),shared_sqlite_test=True)
            try:
                x,y=reg(a,"0"),reg(b,"1")
                ids=[a.submit("a","matmul",P,str(i)) for i in range(4)]
                with concurrent.futures.ThreadPoolExecutor(2) as ex:
                    p=ex.submit(a.claim,"0",x,"1");q=ex.submit(b.claim,"1",y,"2")
                    z=[p.result(),q.result()]
                self.assertEqual(sum(len(l["jobs"]) for l in z),1)
                busy=0 if z[0]["jobs"] else 1
                free=1-busy;sess=[x,y];h=[a,b]
                b.submit("b","matmul",P,"b")
                l=h[free].claim(str(free),sess[free],"other")
                self.assertEqual(len(l["jobs"]),1);self.assertNotIn(l["jobs"][0]["id"],ids)
                finish(h[busy],str(busy),sess[busy],z[busy])
                self.assertEqual(len(h[busy].claim(str(busy),sess[busy],"next")["jobs"]),1)
            finally:a.close();b.close()
    def test_result_ttl_preserves_idempotency_and_receipt(self):
        clock=[1000];h=Hub(":memory:",tenants(),workers(),clock=lambda:clock[0])
        try:
            s=reg(h,"0");j=h.submit("a","matmul",P,"same");l=h.claim("0",s,"1");finish(h,"0",s,l)
            self.assertFalse(h.get("a",j)["result_expired"]);clock[0]+=3
            y=h.get("a",j);self.assertEqual(y["status"],"succeeded");self.assertTrue(y["result_expired"]);self.assertIsNone(y["result"])
            self.assertEqual(h.submit("a","matmul",P,"same"),j);finish(h,"0",s,l)
            self.assertTrue(h.get("a",j)["result_expired"])
        finally:h.close()
    def test_business_exception_savepoint_persists_lease_fence(self):
        c=[1000];h=Hub(":memory:",tenants(),workers(),clock=lambda:c[0],timeout=5)
        try:
            s=reg(h,"0");j=h.submit("a","matmul",P,"x");l=h.claim("0",s,"1");c[0]+=6
            with self.assertRaises(BrokerError):finish(h,"0",s,l)
            self.assertEqual(h.get("a",j)["status"],"lost")
            # Rollback a business mutation, while fencing stays committed.
            with self.assertRaises(BrokerError):
                with h.tx():
                    h.db.execute("UPDATE jobs SET status='succeeded' WHERE id=?",(j,))
                    raise BrokerError("reject")
            self.assertEqual(h.get("a",j)["status"],"lost")
        finally:h.close()
class LongPoll(unittest.TestCase):
    def test_local_wake_no_lock_held_or_missed_notify(self):
        h=Hub(":memory:",tenants(),workers())
        try:
            x=reg(h,"0");ready=threading.Event();original=h.claim
            def instrument(*args):
                v=original(*args);ready.set();return v
            h.claim=instrument
            with concurrent.futures.ThreadPoolExecutor(1) as ex:
                f=ex.submit(h.claim_wait,"0",x,"poll",5);self.assertTrue(ready.wait(2))
                j=h.submit("a","matmul",P,"x");self.assertEqual(f.result(timeout=3)["jobs"][0]["id"],j)
            self.assertEqual(h.local_claim_checks,2)
        finally:h.close()
    def test_cross_replica_bounded_wake(self):
        with tempfile.TemporaryDirectory() as d:
            path=os.path.join(d,"hub");a=Hub(path,tenants(),workers(),shared_sqlite_test=True);b=Hub(path,tenants(),workers(),shared_sqlite_test=True)
            try:
                x=reg(a,"0");ready=threading.Event();original=a.claim
                def instrument(*args):
                    v=original(*args);ready.set();return v
                a.claim=instrument
                with concurrent.futures.ThreadPoolExecutor(1) as ex:
                    f=ex.submit(a.claim_wait,"0",x,"poll",5);self.assertTrue(ready.wait(2))
                    j=b.submit("a","matmul",P,"x");self.assertEqual(f.result(timeout=4)["jobs"][0]["id"],j)
                self.assertEqual(a.claim("0",x,"poll")["jobs"][0]["id"],j)
            finally:a.close();b.close()
    def test_idle_polls_bounded_and_metrics(self):
        h=Hub(":memory:",tenants(),workers())
        try:
            x=reg(h,"0");start=time.monotonic()
            self.assertFalse(h.claim_wait("0",x,"idle",3)["jobs"])
            self.assertGreaterEqual(time.monotonic()-start,2.9)
            self.assertLessEqual(h.local_claim_checks,3)
            self.assertEqual(h.local_claim_checks,h.local_empty_checks)
            self.assertIn("gpu_fabric_empty_claim_checks_total "+str(h.local_empty_checks),h.metrics())
            with self.assertRaises(BrokerError):h.claim_wait("0",x,"bad",6)
        finally:h.close()
if __name__=="__main__":unittest.main()

import unittest,uuid
from hub import Hub,Policy,WorkerPolicy
def parse(text):
    return {line.split()[0]:float(line.split()[1]) for line in text.splitlines() if line and not line.startswith("#")}
class Monitoring(unittest.TestCase):
    def test_shared_gauges_queue_and_fencing(self):
        now=[1000]
        h=Hub(":memory:",{"secret-tenant":Policy(1,5,10**7,100,("matmul",),120,completion_target_seconds=3)},
            {"secret-worker":WorkerPolicy("secret-node","demo-cpu-secret","matmul",10**7,1)},
            clock=lambda:now[0],timeout=5,observers={"secret-observer":{"node":["secret-node"]}})
        try:
            q=lambda:parse(h.metrics())
            self.assertEqual(q()["gpu_fabric_configured_workers"],1)
            self.assertEqual(q()["gpu_fabric_online_workers"],0)
            session=str(uuid.uuid4());h.register("secret-worker",session,"demo-cpu-secret")
            self.assertEqual(q()["gpu_fabric_available_workers"],1)
            job=h.submit("secret-tenant","matmul",{"op":"matmul","a":[[2]],"b":[[3]]},"secret-idempotency")
            now[0]+=4
            m=q();self.assertEqual(m["gpu_fabric_queued_jobs"],1)
            self.assertEqual(m["gpu_fabric_oldest_queued_seconds"],4)
            self.assertEqual(m["gpu_fabric_overdue_active_jobs"],1)
            h.claim("secret-worker",session,"poll")
            self.assertEqual(q()["gpu_fabric_running_jobs"],1)
            h.hardware_event("secret-observer","secret-event","node","secret-node","node_unreachable","secret-detail")
            m=q()
            for metric in ("critical_faults","quarantined_workers","lost_jobs_last_15m"):
                self.assertEqual(m["gpu_fabric_"+metric],1)
            body=h.metrics()
            for value in ("secret",job,session):self.assertNotIn(value,body)
            now[0]+=901
            self.assertEqual(q()["gpu_fabric_lost_jobs_last_15m"],0)
            self.assertEqual(q()["gpu_fabric_critical_faults"],1)
        finally:h.close()
    def test_recent_terminal_window_and_additive_index(self):
        now=[1000]
        h=Hub(":memory:",{"tenant":Policy(1,5,10**7,100,("matmul",),2)},
            {"worker":WorkerPolicy("node","demo-cpu-fixture","matmul",10**7,1)},
            clock=lambda:now[0],timeout=5)
        try:
            payload={"op":"matmul","a":[[2]],"b":[[3]]}
            session=str(uuid.uuid4());h.register("worker",session,"demo-cpu-fixture")
            j=h.submit("tenant","matmul",payload,"failed")
            claim=h.claim("worker",session,"poll")
            h.finish("worker",session,claim["lease"],[{"id":j,"status":"failed","error":"fixture"}],0)
            h.submit("tenant","matmul",payload,"expired")
            now[0]+=3
            m=parse(h.metrics())
            self.assertEqual(m["gpu_fabric_failed_jobs_last_15m"],1)
            self.assertEqual(m["gpu_fabric_expired_jobs_last_15m"],1)
            self.assertEqual(m["gpu_fabric_queued_jobs"],0)
            self.assertTrue(h.db.execute("SELECT 1 FROM sqlite_schema WHERE name='idx_jobs_status_ended'").fetchone())
            now[0]+=901
            m=parse(h.metrics())
            self.assertEqual(m["gpu_fabric_failed_jobs_last_15m"],0)
            self.assertEqual(m["gpu_fabric_expired_jobs_last_15m"],0)
        finally:h.close()

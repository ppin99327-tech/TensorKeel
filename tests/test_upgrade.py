import contextlib
import unittest,tempfile,sqlite3,uuid
from pathlib import Path
from hub import Hub,Policy,WorkerPolicy
from upgrade import stage,transition
from broker import BrokerError

def hub(p):return Hub(str(p),{"t":Policy(1,10,100000,1000,("matmul",))},{"w":WorkerPolicy("n","demo-cpu-w","matmul",100000,1)})
P={"op":"matmul","a":[[2]],"b":[[3]]}
def legacy(p,queued=False):
    h=hub(p);s=str(uuid.uuid4());h.register("w",s,"demo-cpu-w");j=h.submit("t","matmul",P,"one")
    if not queued:
        b=h.claim("w",s,"poll");h.finish("w",s,b["lease"],[{"id":j,"status":"succeeded","result":[[6]]}],0)
    h.close()
    with contextlib.closing(sqlite3.connect(p)) as c, c:c.execute("DELETE FROM hub_meta WHERE k='schema_version'")
    return j

class Upgrade(unittest.TestCase):
    def test_promote_and_preserve_idempotency(self):
        with tempfile.TemporaryDirectory() as d:
            a,b=Path(d)/"a.db",Path(d)/"b.db";j=legacy(a)
            plan=stage(a,b,True);uid=plan["upgrade_id"]
            for path in (a,b):
                with self.assertRaises(ValueError):hub(path)
            transition(a,b,uid,"promote",True)
            with self.assertRaises(ValueError):hub(a)
            with self.assertRaises(ValueError):transition(a,b,uid,"abort",True)
            h=hub(b)
            try:
                self.assertEqual(h.get("t",j)["result"],[[6]])
                self.assertEqual(h.submit("t","matmul",P,"one"),j)
                with contextlib.closing(sqlite3.connect(a)) as source, source:
                    old=source.execute("SELECT session FROM peers WHERE id='w'").fetchone()[0]
                with self.assertRaises(BrokerError):h.register("w",old,"demo-cpu-w")
                self.assertEqual(h.register("w",str(uuid.uuid4()),"demo-cpu-w")["state"],"ready")
            finally:h.close()
    def test_abort_before_promote(self):
        with tempfile.TemporaryDirectory() as d:
            a,b=Path(d)/"a",Path(d)/"b";legacy(a)
            uid=stage(a,b,True)["upgrade_id"]
            transition(a,b,uid,"abort",True)
            h=hub(a);h.close()
            with self.assertRaises(ValueError):hub(b)
    def test_refuse_pending_and_active_hub(self):
        with tempfile.TemporaryDirectory() as d:
            a,b=Path(d)/"a",Path(d)/"b";legacy(a,True)
            with self.assertRaises(ValueError):stage(a,b,True)
            self.assertFalse(b.exists())
            h=hub(a)
            try:
                with self.assertRaises(BlockingIOError):stage(a,b,True)
            finally:h.close()
    def test_version_guard(self):
        with tempfile.TemporaryDirectory() as d:
            a=Path(d)/"a";h=hub(a);h.close()
            with contextlib.closing(sqlite3.connect(a)) as c, c:c.execute("UPDATE hub_meta SET v='999' WHERE k='schema_version'")
            with self.assertRaises(ValueError):hub(a)

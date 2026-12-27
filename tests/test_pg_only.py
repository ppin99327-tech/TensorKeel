"""No silent SQLite fallback when an explicit PG-only runtime is selected."""
import os,subprocess,sys,tempfile,unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
class PGOnly(unittest.TestCase):
    def test_reject_sqlite_without_creating_state(self):
        code="""
import sys
from pathlib import Path
from sqlite_security import SQLITE_ENABLED, SQLITE_OPERATIONAL_ERRORS, connect_checked
from hub import Hub,Policy,WorkerPolicy
from broker import Broker,CPUBackend
assert not SQLITE_ENABLED and not SQLITE_OPERATIONAL_ERRORS
target=str(Path(sys.argv[1])/'local.db')
tenants={'tenant':Policy(1,10,1000000,1000,('matmul',),60)}
workers={'worker':WorkerPolicy('node','demo-cpu-worker','matmul',1000000,1,0,'cpu')}
for run in (lambda:connect_checked(target,'hub'),lambda:Hub(target,tenants,workers),lambda:Broker(target,{},CPUBackend())):
    try:run()
    except RuntimeError as e:assert 'PostgreSQL-only' in str(e), str(e)
    else:raise AssertionError('SQLite fallback allowed')
assert not list(Path(sys.argv[1]).iterdir())
"""
        with tempfile.TemporaryDirectory() as d:
            r=subprocess.run([sys.executable,"-c",code,d],cwd=ROOT,env={**os.environ,"GPU_FABRIC_PG_ONLY":"1"},capture_output=True,text=True,timeout=10)
            self.assertEqual(r.returncode,0,r.stderr)

"""Run targeted actual PG and signed-review tests in the candidate runtime image."""
import os,sys,unittest
from pathlib import Path
if not os.environ.get("GPU_FABRIC_TEST_PG_DSN"):
    raise SystemExit("isolated test DSN required")
root=Path(__file__).parent
sys.path.insert(0,str(root/"tests"))
loader=unittest.TestLoader()
suite=loader.loadTestsFromNames(["test_ha","test_pg_lifecycle","test_pg_real_extended","test_compliance"])
r=unittest.TextTestRunner(verbosity=2).run(suite)
print("AUDIT_PG_TESTS",r.testsRun,"skips",len(r.skipped),"failures",len(r.failures),"errors",len(r.errors),flush=True)
if not r.wasSuccessful() or r.skipped or r.testsRun!=28:
    raise SystemExit("expected 28 passing tests and zero skips")

"""Real PostgreSQL mixed-profile persistence; GPU telemetry/engine results simulated."""
import os
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from broker import BrokerError
from hub import Hub
from software_slices import parse_layout
from storage import PosixStore

from test_heterogeneous_hub import GPU, P, policies, estimators, worker, report, raw, finish
from test_pg_real_extended import isolated


@unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
class RealPGHeterogeneous(unittest.TestCase):
    def test_mixed_profile_receipts_durable_cross_hub_and_isolated_storage(self):
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn, tempfile.TemporaryDirectory() as d:
            st=PosixStore(Path(d)/"objects")
            def new():
                return Hub("",policies(),{"w":worker()},estimators=estimators(),
                           pg_dsn=dsn,blob_store=st,pg_reuse_seconds=30)
            a,b=new(),new()
            try:
                s=str(uuid.uuid4())
                a.register("w",s,GPU,report(),slice_layout_sha256=parse_layout(raw(),"vllm").digest)
                j1=a.submit("a","small",P,"same-key")
                j2=b.submit("b","large",P,"same-key")
                self.assertNotEqual(j1,j2)
                self.assertEqual(a.submit("a","small",P,"same-key"),j1)
                with self.assertRaises(BrokerError):a.submit("a","large",P,"wrong-profile")
                lease=b.claim("w",s,"both")
                self.assertEqual({j["model_profile"] for j in lease["jobs"]},{"small","large"})
                self.assertEqual(a.claim("w",s,"both"),lease)
                self.assertTrue(finish(a,s,lease)["accepted"])
                self.assertTrue(finish(b,s,lease)["duplicate"])
                self.assertIsNone(b.get("a",j2))
                self.assertEqual(b.get("b",j2)["result"]["text"],"large")
                self.assertEqual({r["profile"]:r["requests"] for r in a.llm_metrics()},{"small":1,"large":1})
                self.assertEqual(a.summary()["storage"]["external_refs"],2)
                a.close();a=None
                c=new()
                try:
                    self.assertEqual(c.get("a",j1)["result"]["text"],"small")
                    self.assertEqual(c.get("b",j2)["result"]["text"],"large")
                    self.assertEqual(c.worker_completions()["completed"],{"w":2})
                    self.assertEqual(c.submit("b","large",P,"same-key"),j2)
                    self.assertIsNone(c.get("b",j1))
                    j3=b.submit("a","small",P,"still-good");j4=c.submit("b","large",P,"blocked")
                    b.heartbeat("w",s,report(True))
                    one=c.claim("w",s,"blocked-model")
                    self.assertEqual([j["id"] for j in one["jobs"]],[j3])
                    finish(b,s,one)
                    self.assertEqual(c.get("b",j4)["status"],"queued")
                    c.heartbeat("w",s,report())
                    two=b.claim("w",s,"recovered-model")
                    self.assertEqual([j["id"] for j in two["jobs"]],[j4])
                    finish(c,s,two)
                    self.assertEqual(b.get("b",j4)["result"]["text"],"large")
                    self.assertEqual(c.summary()["storage"]["external_refs"],4)
                finally:c.close()
            finally:
                if a:a.close()
                b.close()

    def test_concurrent_claim_and_round_robin_survives_hub_restart(self):
        import concurrent.futures as cf
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            def new():
                return Hub("",policies(),{"w":worker(1)},estimators=estimators(),
                           pg_dsn=dsn,pg_reuse_seconds=30,timeout=60)
            a,b=new(),new()
            try:
                s=str(uuid.uuid4())
                a.register("w",s,GPU,report(),slice_layout_sha256=parse_layout(raw(),"vllm").digest)
                # A heavily weighted tenant cannot consume the entire parent
                # when the other model has queued work.
                for j in range(6):
                    a.submit("a","small",P,"a-"+str(j))
                b.submit("b","large",P,"b-1")
                b.submit("b","large",P,"b-2")
                with cf.ThreadPoolExecutor(max_workers=2) as pool:
                    claims=[pool.submit(h.claim,"w",s,"race") for h in (a,b)]
                    first,duplicate=(f.result(timeout=5) for f in claims)
                self.assertEqual(first,duplicate)
                self.assertEqual(first["jobs"][0]["model_profile"],"small")
                finish(b,s,first)
                a.close();a=None;b.close();b=None
                c,d=new(),new()
                try:
                    second=c.claim("w",s,"after-restart")
                    self.assertEqual(second["jobs"][0]["model_profile"],"large")
                    self.assertEqual(d.claim("w",s,"after-restart"),second)
                    finish(d,s,second)
                    third=d.claim("w",s,"third")
                    self.assertEqual(third["jobs"][0]["model_profile"],"small")
                    finish(c,s,third)
                    fourth=c.claim("w",s,"fourth")
                    self.assertEqual(fourth["jobs"][0]["model_profile"],"large")
                    finish(d,s,fourth)
                    self.assertEqual(c.worker_completions()["completed"],{"w":4})
                    self.assertEqual({r["profile"]:r["requests"] for r in c.llm_metrics()},{"small":2,"large":2})
                finally:c.close();d.close()
            finally:
                if a:a.close()
                if b:b.close()

    def test_actual_fixture_engine_processes_http_with_postgres(self):
        # Existing actual two-subprocess fixture test, now backed by a real PG
        # ledger and POSIX result store instead of its default SQLite database.
        # No NVIDIA GPU or model weights are used.
        import test_heterogeneous_end_to_end as combined
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn, tempfile.TemporaryDirectory() as d:
            st=PosixStore(Path(d)/"objects")
            def make(_db, *args, **kwargs):
                return Hub("",*args,pg_dsn=dsn,blob_store=st,**kwargs)
            testcase=combined.Combined("test_two_model_tokenizers_profile_ownership_independent_recovery")
            result=unittest.TestResult()
            with patch.object(combined,"Hub",make):
                testcase.run(result)
            self.assertTrue(result.wasSuccessful(),str(result.errors+result.failures))
            self.assertTrue(any(p.is_file() for p in st.root.rglob("*")))


if __name__=="__main__":unittest.main()

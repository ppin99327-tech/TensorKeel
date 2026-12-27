"""Local opt-in tail drain regression, no physical GPU/model."""
import unittest
from unittest.mock import patch
from dataclasses import replace
import test_dynamic_scheduling as fixtures
from test_dynamic_scheduling import worker,policy,request,telemetry,cache
from hub import policy_dict
from benchmark_vllm_policy import tail_matrix

class TailGuard(unittest.TestCase):
    def setUp(self):
        self.fixture=fixtures.Dynamic();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)

    def lab(self,**kwargs):
        f=self.fixture
        h,s=f.hub({"a":policy(**kwargs)},{"hot":worker(1,tail_drain=True),"cool":worker(2,tail_drain=True)})
        h.heartbeat("hot",s["hot"],telemetry(1),cache(.55,2,3));h.heartbeat("cool",s["cool"],telemetry(2),cache(.1))
        return h,s

    def age(self,h,s,seconds=3):
        self.fixture.now+=seconds
        h.heartbeat("hot",s["hot"],telemetry(1),cache(.55,2,3));h.heartbeat("cool",s["cool"],telemetry(2),cache(.1))

    def test_bounded_defer_anchored_to_own_success(self):
        h,s=self.lab()
        j=h.submit("a","llm",request(),"tail");self.age(h,s)
        start=self.fixture.now
        # Simulate recent successful lease intervals; full benchmark below
        # uses actual recorded Hub completions. Fresh peer updates cannot
        # renew the slower worker's own completion window.
        def intervals(wid,session,now):
            return [(start,5),(start-5,5)] if wid=="hot" else [(now,1),(now-1,1)]
        with patch.object(h,"_recent_batch_intervals",side_effect=intervals):
            self.assertFalse(h.claim("hot",s["hot"],"first")["jobs"])
            self.age(h,s,2)
            self.assertFalse(h.claim("hot",s["hot"],"second")["jobs"])
            self.age(h,s,1)
            self.assertEqual(h.claim("hot",s["hot"],"fallback")["jobs"][0]["id"],j)

    def test_without_fresh_successful_peer_no_deferral(self):
        for kind in ("cold","stale","slower","wrong_session"):
            with self.subTest(kind=kind):
                h,s=self.lab()
                j=h.submit("a","llm",request(),"tail");self.age(h,s)
                def intervals(wid,session,now):
                    if wid=="hot":return [(now,5),(now-5,5)]
                    if kind=="cold":return [(now,1)]
                    if kind=="stale":return [(now-3,1),(now-4,1)]
                    if kind=="slower":return [(now,6),(now-6,6)]
                    # The production lookup is constrained to the live session.
                    return [] if session==s["cool"] else [(now,1),(now-1,1)]
                with patch.object(h,"_recent_batch_intervals",side_effect=intervals):
                    self.assertEqual(h.claim("hot",s["hot"],"no_defer")["jobs"][0]["id"],j)

    def test_recent_arrival_and_deadline_are_not_held(self):
        for target in (0,5):
            with self.subTest(target=target):
                h,s=self.lab(completion_target_seconds=target)
                a=h.submit("a","llm",request(),"aged");self.age(h,s,4 if target else 3)
                if not target:h.submit("a","llm",request(),"fresh")
                def intervals(wid,session,now):
                    return [(now,5),(now-5,5)] if wid=="hot" else [(now,1),(now-1,1)]
                with patch.object(h,"_recent_batch_intervals",side_effect=intervals):
                    self.assertIn(a,[j["id"] for j in h.claim("hot",s["hot"],"immediate")["jobs"]])

    def test_large_hidden_peer_backlog_prevents_defer(self):
        h,s=self.lab()
        a=h.submit("a","llm",request(),"small")
        for i in range(25):h.submit("a","llm",request(1024),"large-"+str(i))
        self.age(h,s)
        def intervals(wid,session,now):
            return [(now,5),(now-5,5)] if wid=="hot" else [(now,1),(now-1,1)]
        with patch.object(h,"_recent_batch_intervals",side_effect=intervals):
            self.assertIn(a,[j["id"] for j in h.claim("hot",s["hot"],"backlog")["jobs"]])

    def test_policy_opt_in_and_validation(self):
        self.assertNotIn("tail_drain",policy_dict(worker(1)))
        self.assertIs(policy_dict(worker(1,tail_drain=True))["tail_drain"],True)
        for w in (replace(worker(1),tail_drain=1),replace(worker(1),tail_drain=True,kv_capacity_bytes=0)):
            with self.assertRaisesRegex(ValueError,"tail drain"):self.fixture.hub({"a":policy()},{"w":w})

    def test_matrix_real_ledger_guard_and_no_regression_in_fixtures(self):
        report=tail_matrix();self.assertEqual(len(report["pairs"]),24)
        activated=0
        for pair in report["pairs"]:
            with self.subTest(name=pair["name"],jobs=pair["offered"]):
                base,new=pair["base"],pair["tail_drain"];activated+=new["tail_deferrals"]
                self.assertEqual(base["accepted_by_tenant"],new["accepted_by_tenant"])
                self.assertEqual(new["accepted"],new["completed"])
                self.assertEqual(new["projected_over_budget_batches"],0)
                self.assertEqual(new["quota_violation_ticks"],0)
                self.assertLessEqual(new["synthetic_elapsed_ticks"],base["synthetic_elapsed_ticks"])
                for t in new["synthetic_completion_ticks_p95"]:
                    self.assertLessEqual(new["synthetic_completion_ticks_p95"][t],base["synthetic_completion_ticks_p95"][t])
                if pair["name"]=="mixed" and pair["offered"]==96:
                    self.assertEqual(base["synthetic_completion_ticks_p95"]["standard"],15)
                    self.assertEqual(new["synthetic_completion_ticks_p95"]["standard"],12)
                    self.assertGreater(new["tail_deferrals"],0)
        self.assertGreater(activated,0)
        self.assertEqual(len(report["stress_pairs"]),3)
        # Sudden unobserved changes are explicitly a limitation. Do not
        # assert performance monotonicity for a non-preemptible model lease.
        for pair in report["stress_pairs"]:
            b,n=pair["base"],pair["tail_drain"]
            self.assertEqual(n["accepted"],n["completed"])
            self.assertEqual(b["accepted_by_tenant"],n["accepted_by_tenant"])
            self.assertEqual(n["projected_over_budget_batches"],0)
            self.assertEqual(n["quota_violation_ticks"],0)
        self.assertTrue(any(x["tail_drain"]["synthetic_elapsed_ticks"]>x["base"]["synthetic_elapsed_ticks"] for x in report["stress_pairs"]))

import unittest
from benchmark_vllm_policy import run,SCENARIOS

class Benchmark(unittest.TestCase):
    def test_scenario_completes_and_respects_projected_budget(self):
        legacy=run(False,96); guarded=run(True,96)
        self.assertEqual(legacy["completed"],96)
        self.assertEqual(guarded["completed"],96)
        self.assertGreater(legacy["projected_over_budget_batches"],0)
        self.assertEqual(guarded["projected_over_budget_batches"],0)
        self.assertGreater(legacy["assigned"]["hot"],guarded["assigned"]["hot"])

    def test_guarded_multi_scenario_acceptance_and_quota(self):
        for scenario in SCENARIOS:
            with self.subTest(scenario=scenario):
                previous=run(True,96,scenario,prior=True);current=run(True,96,scenario)
                for report in (previous,current):
                    self.assertEqual(report["completed"],report["accepted"])
                    self.assertEqual(report["accepted"]+sum(report["rejected_by_tenant"].values()),96)
                    self.assertEqual(report["projected_over_budget_batches"],0)
                    self.assertEqual(report["quota_violation_ticks"],0)
                    self.assertGreater(report["completed_reserved_units_by_tenant"]["standard"],0)
                self.assertLessEqual(current["synthetic_elapsed_ticks"],previous["synthetic_elapsed_ticks"])
                if scenario=="saturated":
                    self.assertGreater(sum(current["rejected_by_tenant"].values()),0)

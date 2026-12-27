"""Deterministic harness tests, no physical GPU or waiting for wall-clock minutes."""
import unittest
from benchmark_fault_soak import SoakBudget, SoakGuardError, fault_round, result_metrics

class FakeClock:
    def __init__(self):self.now=0
    def __call__(self):return self.now

class FaultSoakBudgetTests(unittest.TestCase):
    def test_fast_rounds_continue_far_past_old_64_cap(self):
        clock=FakeClock(); budget=SoakBudget(6,600,clock=clock);budget.begin_workload()
        completed=0;elapsed=0
        while budget.next_round(completed,elapsed):
            clock.now+=1
            completed+=1
            elapsed=budget.elapsed()
        self.assertEqual(completed,600)
        self.assertEqual(elapsed,600)

    def test_both_minimum_time_and_rounds_must_pass(self):
        clock=FakeClock();budget=SoakBudget(6,10,clock=clock);budget.begin_workload()
        clock.now=11
        self.assertTrue(budget.next_round(5,11))
        self.assertTrue(budget.next_round(6,9.99))  # logging time cannot fill duration
        self.assertFalse(budget.next_round(6,11))

    def test_round_guard_fails_fast_not_success(self):
        clock=FakeClock();budget=SoakBudget(6,10,max_rounds=10,clock=clock);budget.begin_workload()
        clock.now=1
        with self.assertRaisesRegex(SoakGuardError,"max_rounds"):
            budget.next_round(10,1)

    def test_deadline_independent_of_round_count_and_includes_setup(self):
        clock=FakeClock();budget=SoakBudget(6,10,max_seconds=15,clock=clock)
        clock.now=4;budget.begin_workload()
        clock.now=14
        self.assertEqual(budget.check_deadline(),1)
        clock.now=15
        with self.assertRaisesRegex(SoakGuardError,"max_seconds"):
            budget.next_round(7,11)
        with self.assertRaisesRegex(SoakGuardError,"max_seconds"):
            budget.check_deadline()

    def test_last_round_at_exact_cap_can_pass(self):
        clock=FakeClock();budget=SoakBudget(6,10,max_rounds=6,clock=clock);budget.begin_workload()
        clock.now=10
        self.assertFalse(budget.next_round(6,10))

    def test_guards_bounded_and_valid(self):
        for args in [(5,10,10,30),(6,10,2049,30),(6,601,10,900),(6,10,10,10),(6,10,10,1801)]:
            with self.subTest(args=args),self.assertRaises(ValueError):SoakBudget(*args)

    def test_original_faults_and_periodic_compound_faults(self):
        self.assertEqual([i for i in range(1,52) if fault_round(i)],[3,5,19,35,51])

    def test_metrics_include_only_verified_phases_and_nearest_rank_p95(self):
        phases=[{"jobs":128,"affected_slots":0,"fault_recovery_s":None},
                {"jobs":128,"affected_slots":49,"fault_recovery_s":4.2}]
        result=result_metrics(phases,list(range(1,257)),20)
        self.assertEqual(result["verified_jobs_per_s"],12.8)
        self.assertEqual(result["p95_client_latency_s"],244)
        self.assertEqual(result["fault_recoveries_measured"],1)
        self.assertEqual(result["max_fault_recovery_s"],4.2)
        empty=result_metrics([],[],0)
        self.assertIsNone(empty["verified_jobs_per_s"])
        self.assertIsNone(empty["p95_client_latency_s"])

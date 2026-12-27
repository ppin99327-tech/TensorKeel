import copy
import unittest

from enterprise_resilience import maintenance_plan, rehearse, snapshot_digest


def inventory():
    slots = []
    for i in range(8):
        slots.append(dict(gpu_id=f"GPU-{i}", node=f"n{i//2}",
                          rack=f"r{i//4}", power_domain=f"p{i//4}",
                          network_domain=f"net{i//4}", site="site-a",
                          profile="inference", trust_domain="alpha", state="ready"))
    return dict(revision="synthetic-v1", slots=slots,
                workloads=[dict(id="j0", gpu_id="GPU-0", profile="inference",
                                trust_domain="alpha", restartable=True),
                           dict(id="j1", gpu_id="GPU-1", profile="inference",
                                trust_domain="alpha", restartable=True)],
                reservations=[dict(profile="inference", trust_domain="alpha", min_free=1, min_ready=3)])


def fault(kind, value):
    return dict(kind=kind, value=value)


def scenario(*faults):
    return dict(name="scenario", faults=list(faults))


class ResilienceTest(unittest.TestCase):
    def test_correlated_union_and_unique_restart_targets(self):
        s = inventory()
        report = rehearse(s, [scenario(fault("node", "n0"), fault("rack", "r0"))])
        plan = report["scenarios"][0]
        self.assertEqual(plan["selected_fault_gpu_ids"], ["GPU-0", "GPU-1", "GPU-2", "GPU-3"])
        self.assertTrue(plan["feasible"])
        self.assertEqual({m["destination_gpu"] for m in plan["restart_recommendations"]},
                         {"GPU-4", "GPU-5"})
        self.assertEqual(plan["capacity"][0]["free_after_restarts"], 2)
        self.assertEqual(s, inventory())

    def test_multiple_failures_reserve_blocks_restart(self):
        r = rehearse(inventory(), [scenario(fault("rack", "r0"),
                                             fault("node", "n2"))])["scenarios"][0]
        self.assertFalse(r["feasible"])
        self.assertEqual(r["blocked_workloads"][0]["reason"], "no_compatible_slot_above_reserve")
        self.assertEqual(r["capacity"][0]["ready_shortfall"], 1)
        self.assertEqual(r["capacity"][0]["free_after_restarts"], 1)

    def test_incompatible_trust_never_accepted(self):
        s = inventory()
        for slot in s["slots"][4:]:
            slot["trust_domain"] = "beta"
        r = rehearse(s, [scenario(fault("rack", "r0"))])["scenarios"][0]
        self.assertFalse(r["feasible"])
        self.assertEqual(len(r["restart_recommendations"]), 0)

    def test_non_restartable_and_draining(self):
        s = inventory()
        s["workloads"][0]["restartable"] = False
        s["slots"][2]["state"] = "draining"
        s["slots"][3]["state"] = "offline"
        r = rehearse(s, [scenario(fault("node", "n0"))])["scenarios"][0]
        self.assertEqual(r["blocked_workloads"][0]["reason"], "not_restartable")
        self.assertEqual(r["restart_recommendations"][0]["destination_gpu"], "GPU-4")

    def test_empty_capacity_fails_and_unknown_faults_rejected(self):
        self.assertFalse(rehearse(inventory(), [scenario(fault("site", "site-a"))])["all_feasible"])
        for f in [fault("unknown", "v"), fault("node", "missing")]:
            with self.assertRaises(ValueError):
                rehearse(inventory(), [scenario(f)])

    def test_reject_duplicate_and_inconsistent_inventory(self):
        s = inventory()
        s["slots"].append(copy.deepcopy(s["slots"][0]))
        with self.assertRaises(ValueError):
            rehearse(s, [])
        s = inventory()
        s["slots"][1]["site"] = "site-b"
        with self.assertRaises(ValueError):
            rehearse(s, [])
        s = inventory()
        s["workloads"][1]["gpu_id"] = "GPU-0"
        with self.assertRaises(ValueError):
            rehearse(s, [])

    def test_plan_requires_attestation_and_current_digest(self):
        s = inventory()
        d = snapshot_digest(s)
        fs = [fault("node", "n0")]
        with self.assertRaises(ValueError):
            maintenance_plan(s, fs, operator="operator", expected_sha256=d)
        with self.assertRaises(ValueError):
            maintenance_plan(s, fs, operator="operator", expected_sha256="wrong", authorized=True)
        changed = copy.deepcopy(s)
        changed["revision"] = "later"
        with self.assertRaises(ValueError):
            maintenance_plan(changed, fs, operator="operator", expected_sha256=d, authorized=True)
        r = maintenance_plan(s, fs, operator="operator", expected_sha256=d, authorized=True)
        self.assertTrue(r["safe_to_consider"])
        self.assertFalse(r["execution_authorized"])
        self.assertEqual(r["live_changes"], 0)

    def test_128_slots_plus_reserve(self):
        s = dict(revision="128-hypothetical", slots=[], workloads=[], reservations=[
            dict(profile="matmul", trust_domain="team", min_ready=128, min_free=0)])
        for i in range(136):
            s["slots"].append(dict(gpu_id=f"GPU-{i}", node=f"n{i//8}",
                                   rack=f"r{i//32}", power_domain=f"p{i//32}",
                                   network_domain=f"network{i//32}", site="site-a",
                                   state="ready", profile="matmul", trust_domain="team"))
        r = rehearse(s, [scenario(fault("node", "n0")),
                         dict(name="2nodes", faults=[fault("node", "n0"), fault("node", "n1")])])
        self.assertTrue(r["scenarios"][0]["feasible"])
        self.assertEqual(r["scenarios"][0]["capacity"][0]["ready_slots"], 128)
        self.assertFalse(r["scenarios"][1]["feasible"])
        self.assertEqual(r["scenarios"][1]["capacity"][0]["ready_shortfall"], 8)


if __name__ == "__main__":
    unittest.main()

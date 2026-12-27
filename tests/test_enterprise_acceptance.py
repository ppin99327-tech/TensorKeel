import unittest

from enterprise_acceptance import inventory, run


class EnterpriseLocalRehearsal(unittest.TestCase):
    def test_fixture_inventory_unique_and_bounded(self):
        slots = inventory(128)
        self.assertEqual(len(slots), 128)
        self.assertEqual(len({p.physical_id for p, _ in slots.values()}), 128)
        self.assertEqual(len({t["model"] for _, t in slots.values()}), 4)
        with self.assertRaises(ValueError):
            inventory(129)

    def test_single_slot_no_survivor_and_process_restart(self):
        result = run(1)
        self.assertTrue(result["passed"])
        self.assertEqual(result["degraded_retries"], 0)
        self.assertEqual(result["stale_receipts_rejected"], 1)
        self.assertEqual(result["fresh_sessions"], 1)
        self.assertEqual(result["restarted_gateway_results"], 1)

    def test_multifault_degraded_service_and_process_restart(self):
        result = run(16)
        self.assertTrue(result["passed"])
        self.assertEqual(result["logical_incidents"], 6)
        self.assertEqual(result["quarantined_union"], 9)
        self.assertEqual(result["degraded_retries"], 9)
        self.assertEqual(result["cross_tenant_denials"], 16)
        self.assertEqual(result["restarted_gateway_results"], 16)

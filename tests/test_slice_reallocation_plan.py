import unittest,copy
from test_hetero_config import layout
from software_slices import parse_layout
from slice_reallocation_plan import plan

class Reallocation(unittest.TestCase):
    def inputs(self):
        old=layout();new=copy.deepcopy(old)
        # reclaim unassigned alpha reservation from 3072 to 2560; no
        # model workspace/KV component may exceed new total.
        new["slices"][0]["memory_mib"]=2560
        new["slices"][0]["workspace_mib"]=512
        owners={s["tenant"]:{"software_slice_only":True,"profiles":[s["profile"]]} for s in new["slices"]}
        snapshot={"observed_at":1000,"summary":{"workers":[{"id":"parent","drained":True,"state":"offline","faults":[],"software_slice_layout":old,"software_slice_layout_sha256":parse_layout(old,"vllm").digest}],"queues":[]}}
        return old,new,snapshot,owners
    def test_reviewed_change_never_applies(self):
        old,new,snapshot,owners=self.inputs()
        r=plan(old,new,"parent",snapshot,owners,1001)
        self.assertTrue(r["snapshot_preconditions_clear"]);self.assertFalse(r["safe_to_apply_live"])
        self.assertFalse(r["live_mutation_performed"]);self.assertEqual(r["new_unallocated_mib"]-r["old_unallocated_mib"],512)
        self.assertEqual(len(r["changes"]),1)
        self.assertEqual(r["plan_sha256"],plan(old,new,"parent",snapshot,owners,1001)["plan_sha256"])
    def test_dirty_snapshot_and_stale_or_wrong_layout(self):
        old,new,snapshot,owners=self.inputs()
        snapshot["summary"]["workers"][0]["state"]="ready"
        snapshot["summary"]["queues"]=[{"profile":"model-a","queued":1}]
        r=plan(old,new,"parent",snapshot,owners,1001)
        self.assertFalse(r["snapshot_preconditions_clear"]);self.assertGreaterEqual(len(r["snapshot_blockers"]),2)
        with self.assertRaises(ValueError):plan(old,new,"parent",snapshot,owners,1061)
        snapshot["summary"]["workers"][0]["software_slice_layout_sha256"]="0"*64
        with self.assertRaisesRegex(ValueError,"old layout"):plan(old,new,"parent",snapshot,owners,1001)
    def test_invalid_new_owner_or_budget(self):
        old,new,snapshot,owners=self.inputs()
        bad=copy.deepcopy(owners);bad["alpha"]["profiles"]=["model-b"]
        with self.assertRaises(ValueError):plan(old,new,"parent",snapshot,bad,1001)
        new["slices"][0]["memory_mib"]=1
        with self.assertRaises(ValueError):plan(old,new,"parent",snapshot,owners,1001)

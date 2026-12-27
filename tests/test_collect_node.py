import unittest
from deploy.collect_node import parse
A="GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
B="GPU-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
class NodeInventory(unittest.TestCase):
    def test_two_cards_and_mig_rejected(self):
        r=parse(f"{A}, NVIDIA A100, 40960, Disabled\n{B}, NVIDIA L4, 24576, [N/A]","node-01")
        self.assertEqual(r["uuids"],[A,B])
        with self.assertRaises(ValueError):parse(f"{A}, NVIDIA A100, 40960, Enabled","node-01")
        with self.assertRaises(ValueError):parse(f"{A}, NVIDIA A100, 40960, Disabled\n{A}, NVIDIA A100, 40960, Disabled","node-01")
if __name__=="__main__":unittest.main()

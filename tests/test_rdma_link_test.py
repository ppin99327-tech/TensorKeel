import unittest
from rdma_link_test import commands
class LinkPlanTests(unittest.TestCase):
    def test_bounded_explicit_command_generation(self):
        p=commands("10.0.1.2","10.0.1.3")
        self.assertIn("rping -s -a 10.0.1.2",p["server_command"])
        self.assertIn("rping -c -I 10.0.1.3 -a 10.0.1.2",p["client_command"])
        self.assertIn("-C 64 -S 256 -V -v",p["client_command"])
        self.assertFalse(p["actual_rdma_verified"])
        self.assertFalse(p["gpu_rdma_verified"])
    def test_refuses_public_wildcard_dns_and_unbounded_tests(self):
        for server,client in (("0.0.0.0","10.0.0.1"),("127.0.0.1","10.0.0.1"),("1.1.1.1","10.0.0.1"),("foo","10.0.0.1"),("10.0.0.1","10.0.0.1")):
            with self.assertRaises(ValueError):commands(server,client)
        for args in ((1,64,256),(18515,0,256),(18515,1000,256),(18515,64,2**20)):
            with self.assertRaises(ValueError):commands("10.0.0.1","10.0.0.2",*args)

import tempfile,unittest
from test_fabric_model_console import ConsoleLab
class DistributionHTTP(unittest.TestCase):
    def test_admin_publish_and_fetch_actual_fixture_files(self):
        with tempfile.TemporaryDirectory() as d,ConsoleLab(d,distribution=True) as lab:
            self.assertTrue(lab.request("/admin/model-center")[1]["distribution_enabled"])
            p=lab.task("plan",{"stage_id":"stage-a"})
            installed=lab.task("install",{"spec":{"stage_id":"stage-a"},"expected_plan_sha256":p["result"]["plan_sha256"]})
            aid=installed["result"]["artifact_id"]
            self.assertEqual(lab.task("publish",{"artifact_id":aid})["status"],"succeeded")
            pub=lab.task("repository_catalog",{})
            self.assertEqual(pub["result"]["catalog"][0]["artifact_id"],aid)
            f=lab.task("fetch",{"artifact_id":aid})
            self.assertTrue(f["result"]["complete"])
            self.assertEqual(lab.task("cache_catalog",{})["result"]["catalog"][0]["artifact_id"],aid)
            self.assertTrue(any(r["action"]=="model_fetch_succeeded" for r in lab.hub.events()))
            self.assertEqual(lab.request("/admin/model-center","viewer",{"action":"fetch","spec":{"artifact_id":aid}})[0],403)

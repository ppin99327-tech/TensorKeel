import unittest,json,re
from pathlib import Path
from api_contract import document
from deploy.helm_values import render

class HelmValues(unittest.TestCase):
    def test_chart_version_matches_gateway(self):
        meta=Path("charts/gpu-fabric/Chart.yaml").read_text()
        version=document()["info"]["version"]
        for field in ("version","appVersion"):
            value=re.search(r"^"+field+r":\s*([^\n]+)$",meta,re.M)
            self.assertIsNotNone(value)
            self.assertEqual(value.group(1).strip().strip('"'),version)

    def test_scoped_manifest_for_helm(self):
        with open("cluster.example.json") as f:conf=json.load(f)
        a=render(conf,"gf-test","local/image:dev","existing-secret")
        self.assertEqual(len(a["objects"]),7)
        self.assertTrue(all(o["metadata"]["namespace"]=="gf-test" for o in a["objects"]))
        self.assertFalse(any(o["kind"]=="Secret" for o in a["objects"]))
        h=next(o for o in a["objects"] if o["metadata"]["name"]=="gf-hub" and o["kind"]=="Deployment")
        self.assertEqual(h["spec"]["template"]["spec"]["containers"][0]["readinessProbe"]["httpGet"]["path"],"/readyz")
        conf["simulation_only"]=True
        with self.assertRaises(ValueError):render(conf,"gf-test","local/image:dev","existing-secret")
    def test_ha_requires_external_pg_secret(self):
        with open("cluster.example.json") as f:conf=json.load(f)
        a=render(conf,"gf-test","hub","tokens","worker","existing-pg")
        h=next(o for o in a["objects"] if o["metadata"]["name"]=="gf-hub" and o["kind"]=="Deployment")
        self.assertEqual(h["spec"]["replicas"],3)
        self.assertFalse(any(o["kind"]=="PersistentVolumeClaim" for o in a["objects"]))

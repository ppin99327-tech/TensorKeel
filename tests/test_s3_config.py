import json,tempfile,unittest
from pathlib import Path
from storage import S3Store,validate_s3_origin
from deploy.pool import make_pool

class Config(unittest.TestCase):
    def test_requires_strict_https_origin(self):
        for x in ("http://localhost:9000","https://user:password@host","https://host/path","https://host/?q=x","https://host/#fragment","https://host:bad","https://host\\bad","https://host\x00","https://host\n","",123):
            with self.subTest(endpoint=x),self.assertRaises(ValueError):validate_s3_origin(x)
        self.assertEqual(validate_s3_origin("https://127.0.0.1:9000/"),"https://127.0.0.1:9000")
        self.assertEqual(validate_s3_origin("https://[::1]:9000"),"https://[::1]:9000")
        self.assertIsNone(validate_s3_origin(None))
    def test_ca_file_and_identity_validation(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ValueError):S3Store("bucket",endpoint="https://store",client=object(),ca_file=str(Path(d)/"missing"))
            with self.assertRaises(ValueError):S3Store("bucket",client=object(),logical_identity=123)
            ca=Path(d)/"ca.crt";ca.write_text("fixture")
            self.assertEqual(S3Store("b",endpoint="https://store/",client=object(),logical_identity="logical",ca_file=str(ca)).identity,"s3:logical")
    def test_kubernetes_private_ca_mounted_only_to_hub(self):
        cfg=json.loads(Path("cluster.example.json").read_text())
        cfg["result_storage"]={"kind":"s3","bucket":"fixture","endpoint":"https://object-store","identity":"fixture","ca_file":"/s3-ca/ca.crt","ca_secret":"gf-s3-ca","credential_envs":["AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY"]}
        manifests=make_pool("gf-ci","gf:fixture",cfg,"gf-tokens")["items"]
        deps={x["metadata"]["name"]:x["spec"]["template"]["spec"] for x in manifests if x["kind"]=="Deployment"}
        self.assertIn({"name":"s3-ca","secret":{"secretName":"gf-s3-ca","items":[{"key":"ca.crt","path":"ca.crt"}]}},deps["gf-hub"]["volumes"])
        self.assertIn({"name":"s3-ca","mountPath":"/s3-ca","readOnly":True},deps["gf-hub"]["containers"][0]["volumeMounts"])
        for n,d in deps.items():
            if n!="gf-hub":
                self.assertFalse(any(x["name"].startswith("AWS_") for x in d["containers"][0]["env"]))
                self.assertFalse(any(x["name"]=="s3-ca" for x in d.get("volumes",[])))
        cfg["result_storage"]["ca_file"]="/unsafe/cert.pem"
        with self.assertRaises(ValueError):make_pool("gf-ci","gf:fixture",cfg,"gf-tokens")

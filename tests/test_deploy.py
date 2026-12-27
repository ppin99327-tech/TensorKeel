import unittest
from deploy.generate import manifests
class Test(unittest.TestCase):
    def test_cuda_full_only(self):
        m=manifests("ns","image","cuda","secret")
        d=next(x for x in m["items"] if x["kind"]=="Deployment")["spec"]["template"]["spec"]
        self.assertEqual(d["containers"][0]["resources"]["limits"]["nvidia.com/gpu"],1)
        self.assertEqual(d["nodeSelector"]["nvidia.com/gpu.sharing-strategy"],"none")
        self.assertEqual(d["nodeSelector"]["nvidia.com/mig.strategy"],"none")
        self.assertEqual(d["automountServiceAccountToken"],False)
    def test_inference_one_gpu_only(self):
        m=manifests("ns","image","vllm","secret","model-image","pvc")
        d=next(x for x in m["items"] if x["kind"]=="Deployment")["spec"]["template"]["spec"]
        self.assertEqual(sum(c["resources"]["limits"].get("nvidia.com/gpu",0) for c in d["containers"]),1)
        self.assertIn("127.0.0.1",d["containers"][1]["command"])
        self.assertEqual(next(x for x in m["items"] if x["kind"]=="Service")["spec"]["type"],"ClusterIP")
if __name__=="__main__":unittest.main()

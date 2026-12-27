import unittest,json
from deploy.pool import make_pool
class Test(unittest.TestCase):
    def test_cpu_demo(self):
        with open("cluster.example.json") as f:c=json.load(f)
        objs=make_pool("test","image",c,"secrets")["items"]
        ds=[o for o in objs if o["kind"]=="Deployment"]
        self.assertEqual(len(ds),3)
        self.assertTrue(all(d["spec"]["replicas"]==1 for d in ds))
        self.assertEqual(next(o for o in objs if o["kind"]=="Service")["spec"]["type"],"ClusterIP")
        c["workers"]["worker-a"]["backend"]="cuda";c["workers"]["worker-a"]["physical_id"]="GPU-12345678-1234-1234-1234-123456789abc"
        objs=make_pool("test","image",c,"secrets")["items"]
        p=next(o for o in objs if o["metadata"]["name"]=="gf-worker-a")["spec"]["template"]["spec"]
        self.assertEqual(p["containers"][0]["resources"]["limits"]["nvidia.com/gpu"],1)
        self.assertEqual(p["nodeSelector"]["nvidia.com/gpu.sharing-strategy"],"none")
        self.assertEqual(p["nodeSelector"]["nvidia.com/mig.strategy"],"none")
if __name__=="__main__":unittest.main()

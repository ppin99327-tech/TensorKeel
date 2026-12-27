import copy,json,unittest
from deploy.pool import make_pool
from deploy.ha import ha_pool

def config(pg=True,s3=False):
    with open("cluster.example.json") as f:c=json.load(f)
    c["network_policy"]={"mode":"strict","clients":[{"namespace":"clients","labels":{"role":"client"}},{"namespace":"monitor","labels":{"role":"prometheus"}}],"dns":{"namespace":"kube-system","labels":{"k8s-app":"kube-dns"}}}
    if pg:c["network_policy"]["postgres"]=[{"namespace":"data","labels":{"cnpg.io/cluster":"gf-postgres"},"port":5432}]
    if s3:
        c["network_policy"]["s3"]=[{"cidr":"10.10.10.9/32","port":443}]
        c["result_storage"]={"kind":"s3","credential_envs":["AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY"]}
    c["transport_security"]={"tls_secret":"tls","worker_ca_secret":"ca","hub_credentials_secret":"hub-auth"}
    return c

def render(c,pg=True):
    return (ha_pool("pool","hub","worker",c,"worker-tokens","pg") if pg else make_pool("pool","hub",c,"worker-tokens"))["items"]

class StrictDeploy(unittest.TestCase):
    def test_least_privilege_and_tls(self):
        objs=render(config(s3=True))
        h=next(x for x in objs if x["kind"]=="Deployment" and x["metadata"]["name"]=="gf-hub")
        w=next(x for x in objs if x["kind"]=="Deployment" and x["metadata"]["name"]=="gf-worker-a")
        hp=h["spec"]["template"]["spec"];wp=w["spec"]["template"]["spec"]
        hc=hp["containers"][0];wc=wp["containers"][0]
        self.assertIn("--tls-cert",hc["args"]);self.assertEqual(hc["readinessProbe"]["httpGet"]["scheme"],"HTTPS")
        self.assertIn("--credential-file",hc["args"]);self.assertNotIn("ADMIN_TOKEN",[x["name"] for x in hc["env"]])
        self.assertEqual({x["name"] for x in hc["env"]},{"GPU_FABRIC_PG_DSN","AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY"})
        self.assertIn("https://gf-hub.pool.svc:8090",wc["args"]);self.assertNotIn("--private-test-http",wc["args"])
        self.assertEqual([x["name"] for x in wc["env"]],["WORKER_A_TOKEN"])
        self.assertFalse(any(x["name"] in ("hub-credentials","hub-tls") for x in wp["volumes"]))
        v=next(x for x in hp["volumes"] if x["name"]=="hub-credentials")
        self.assertEqual(v["secret"]["defaultMode"],0o440)
        self.assertFalse(any(x["kind"]=="Secret" for x in objs))
        policies={x["metadata"]["name"]:x["spec"] for x in objs if x["kind"]=="NetworkPolicy"}
        self.assertEqual(set(policies),{"gf-hub-private","gf-worker-private"})
        hub,worker=policies["gf-hub-private"],policies["gf-worker-private"]
        self.assertEqual(hub["policyTypes"],["Ingress","Egress"]);self.assertEqual(worker["ingress"],[])
        self.assertEqual({p["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"] for p in hub["ingress"][0]["from"]},{"pool","clients","monitor"})
        self.assertTrue(all("podSelector" in p for p in hub["ingress"][0]["from"]))
        self.assertEqual(len(hub["egress"]),3);self.assertEqual(len(worker["egress"]),2)
        self.assertEqual(worker["egress"][1]["ports"],[{"protocol":"TCP","port":8090}])
    def test_fail_closed(self):
        cases=[]
        c=config();c.pop("transport_security");cases.append(c)
        c=config();c["network_policy"]["clients"]=[{"namespace":"clients","labels":{}}];cases.append(c)
        c=config();c["network_policy"]["clients"]=[{"namespace":"pool","labels":{"role":"client"}}];cases.append(c)
        c=config();c["network_policy"]["postgres"]=[{"cidr":"0.0.0.0/0","port":5432}];cases.append(c)
        c=config();c["network_policy"]["postgres"]=[{"namespace":"data","labels":{},"port":5432}];cases.append(c)
        c=config();c["network_policy"].pop("postgres");cases.append(c)
        c=config();c["network_policy"]["worker_egress"]=[];cases.append(c)
        c=config();c["transport_security"]["worker_ca_secret"]="tls";cases.append(c)
        c=config();c["transport_security"]["hub_credentials_secret"]="worker-tokens";cases.append(c)
        c=config();c["network_policy"]["s3"]=[{"cidr":"10.1.2.3/32","port":443}];cases.append(c)
        for i,c in enumerate(cases):
            with self.subTest(i=i),self.assertRaises(ValueError):render(c)
    def test_development_compatibility_and_database_mode(self):
        c=config(pg=False)
        objs=render(c,pg=False);self.assertEqual(sum(x["kind"]=="NetworkPolicy" for x in objs),2)
        with self.assertRaises(ValueError):render(c,pg=True)
        c.pop("network_policy");c.pop("transport_security")
        self.assertEqual(sum(x["kind"]=="NetworkPolicy" for x in render(c,pg=False)),1)

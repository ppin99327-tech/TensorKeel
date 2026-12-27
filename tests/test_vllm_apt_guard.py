import unittest
from vllm_apt_guard import *
def row(n,v,path=None,owner=None):
    return {"name":n,"version":v,"path":path or "/usr/local/lib/python3.14/dist-packages/"+n,"owners":[owner] if owner else [],"installer":"" if owner else "uv","record":not bool(owner)}
def before():
    allrows=[row(n,v) for n,v in KNOWN_BACKEND.items()]
    for n,(old,new,owner) in TARGETS.items():
        allrows.extend((row(n,old,"/usr/lib/python3/dist-packages/"+("PyJWT" if n=="pyjwt" else n)+"-"+old+".dist-info",owner),row(n,new,"/usr/local/lib/python3.14/dist-packages/"+n+"-"+new+".dist-info")))
        if n=="cryptography":allrows.append(row(n,old,"/usr/lib/python3/dist-packages/cryptography.egg-info",owner))
    allrows += [row("lazr.restfulclient","0.14","/usr/lib/python3/dist-packages/lazr","python3-lazr.restfulclient"),row("other","1")]
    return sorted(allrows,key=lambda r:(r["name"],r["version"],r["path"]))
RAW="""nixl 1.5.2 requires nixl-cu12, which is not installed.
lmcache 0.5.8 has requirement opentelemetry-api<=1.40.0, but you have opentelemetry-api 1.45.2.
lmcache 0.5.8 has requirement opentelemetry-exporter-prometheus<=0.61b0, but you have opentelemetry-exporter-prometheus 0.66b2.
torch 2.14.0+cu132 has requirement nvidia-nccl-cu13==2.30.7, but you have nvidia-nccl-cu13 2.32.3.
"""
class Guard(unittest.TestCase):
    def test_exact_purge(self):
        raw="\n".join("Purg "+n+" [1]" for n in sorted(PURGE))
        self.assertEqual(simulated_removals(raw),PURGE)
        for bad in (raw+"\nInst libc6 [1]",raw+"\nConf anything",raw+"\nPurg libc6",raw+"\nPurg python3-cryptography","\n".join(raw.splitlines()[:-1])):
            with self.assertRaises(ValueError):simulated_removals(bad)
    def test_exact_ownership_and_versions(self):
        b=before();validate_before(b)
        for changed in ("owner","version","extra"):
            b=before()
            old=next(r for r in b if r["name"]=="cryptography" and r["version"]=="41.0.7")
            if changed=="owner":old["owners"]=["not-approved"]
            if changed=="version":old["version"]="41.0.8"
            if changed=="extra":b.append(row("other","2"))
            with self.assertRaises(ValueError):validate_before(b)
    def test_post_purge_preserves_all_local_and_native(self):
        b=before();a=[r for r in b if not r["owners"]];native={**{n:"1" for n in PURGE},"libc6:amd64":"2"};after={"libc6:amd64":"2"}
        validate_after(b,a,native,after)
        for bad_a,bad_n in ((a[:-1],after),(a,{**after,"unexpected":"1"}),(a,{"libc6:amd64":"3"}),(a+[b[0]],after)):
            with self.assertRaises(ValueError):validate_after(b,bad_a,native,bad_n)
    def test_classification_is_not_gate_pass(self):
        r=classify_check(1,RAW);self.assertTrue(r["matches_exact_upstream_conflicts"]);self.assertFalse(r["strict_dependency_gate_passed"]);self.assertEqual(r["raw_stdout"],RAW)
        self.assertFalse(classify_check(1,RAW+"unexpected 1 requires something, which is not installed.")["matches_exact_upstream_conflicts"])
        self.assertFalse(classify_check(1,RAW.replace("2.30.7","2.30.6"))["matches_exact_upstream_conflicts"])
        self.assertFalse(classify_check(0,RAW)["matches_exact_upstream_conflicts"])
        # Even an unexpected clean pip check cannot grant engineering approval.
        self.assertTrue(classify_check(0,"No broken requirements found.")["strict_dependency_gate_passed"])
if __name__=="__main__":unittest.main()

import copy,json,os,subprocess,sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from distributed_apt_guard import PURGE,ALLOWED,simulated_removals,installed
from ci_distributed_hardened import (ROOT,BASE,CONFIG,LOCK,SECURITY_PREVIOUS,NOTICES,DISTRO,DUPLICATES,plan,context,verify_context,validate_base,validate_final,scan_cleanup,check_lock)
from gpu_image_delivery import sha

def pkg(n,v,system=False):
    root="/usr/lib/python3/dist-packages/" if system else "/usr/local/lib/python3.12/dist-packages/"
    return {"name":n,"version":v,"origin":root+n+"-"+v+".dist-info"}

def base():
    p={"python":"3.12","machine":"x86_64","os":"Linux","uid":1000,"cuda":"12.6","packages":[pkg("torch","2.14.1+cu126"),pkg("sympy","1.14.0"),pkg("pyyaml","6.0.1",True)],"os_packages":{"python3":"3.12.3","python3.12":"3.12.3","libpython3.12-stdlib":"3.12.3",**{n:"1" for n in PURGE}},"notices":{},"cpu_reference":None,"gpu_validated":False}
    for n,vs in DUPLICATES.items():
        p["packages"] += [pkg(n,v,v==DISTRO[n]) for v in sorted(vs)]
    p["packages"] += [pkg(n,v) for n,v in SECURITY_PREVIOUS.items()]
    return p

def final():
    b=base();b["packages"]=[d for d in b["packages"] if d["name"] not in set(DUPLICATES)|set(SECURITY_PREVIOUS)]+[pkg(n,d["version"]) for n,d in LOCK.items()]+[pkg("wheel","0.48.0")]
    for n in PURGE:del b["os_packages"][n]
    b["notices"]={n:sha(ROOT/n) for n in NOTICES}
    b["cpu_reference"]={"torch_version":"2.14.1+cu126","torch_cuda_build":True,"cuda_available":False,"distributed_available":True,"gloo_compiled":True,"nccl_compiled":True,"reference_matrix":[[19,22],[43,50]],"gpu_execution":False,"evaluation_execution_blocked":True}
    return b

class DistributionRepair(unittest.TestCase):
    def test_exact_apt_simulation_guard(self):
        good="Reading package lists...\nPurg python3-pip [24.0+dfsg]\nPurg python3-wheel [0.42.0]\nPurg python3-setuptools [68.1.2]\nPurg linux-libc-dev [6.8.0]\n"
        self.assertEqual(simulated_removals(good),PURGE)
        self.assertEqual(simulated_removals(good+"Purg libc6-dev [2.39]\n"),PURGE|{"libc6-dev"})
        for bad in (good+"Remv python3 [3.12]\n",good+"Remv libstdc++6 [13]\n",good+" Purg libpython3.12 [3.12]\n",good+"Inst replacement (1)\n",good+"Conf python3 (3.12)\n",good+"Purg python3-pip [24.0]\n",good.replace("Purg python3-wheel [0.42.0]\n",""),"Purg /tmp/foo\n"):
            with self.subTest(bad=bad),self.assertRaises(ValueError):simulated_removals(bad)
        self.assertEqual(installed("ii \tpython3\t3.12\nhi \tpython3-wheel\t0.42\nrc \told\t1\n"),{"python3":"3.12","python3-wheel":"0.42"})

    def test_observed_duplicate_origins_strictly_checked(self):
        b=base();self.assertEqual(len(validate_base(b)["setuptools"]),2)
        for fault in ("missing","different_version","wrong_origin","third_copy","unknown_duplicate","gpu"):
            bad=copy.deepcopy(b);p=next(x for x in bad["packages"] if x["name"]=="pip" and x["version"]=="24.0")
            if fault=="missing":bad["packages"].remove(p)
            elif fault=="different_version":p["version"]="25.0"
            elif fault=="wrong_origin":p["origin"]="/usr/local/lib/python3.12/dist-packages/pip-24.0.dist-info"
            elif fault=="third_copy":bad["packages"].append(dict(p))
            elif fault=="unknown_duplicate":bad["packages"].append(pkg("sympy","1.13.0"))
            else:bad["gpu_validated"]=True
            with self.subTest(fault=fault),self.assertRaises(ValueError):validate_base(bad)

    def test_final_repair_does_not_suppress_duplicates_or_backend_failure(self):
        b=base();p=final()
        self.assertEqual(validate_final(p,b)["setuptools"],"84.1.0")
        for fault in ("duplicate","os_package","bad_hash","torch_drift","missing_local","new_local","wrong_cpu","nccl_false","gpu_true","system_pip","old_setuptools","old_filelock","missing_pillow"):
            bad=copy.deepcopy(p)
            if fault=="duplicate":bad["packages"].append(pkg("pip","24.0",True))
            elif fault=="os_package":bad["os_packages"]["python3-wheel"]="0.42"
            elif fault=="bad_hash":bad["notices"]["LICENSE"]="0"*64
            elif fault=="torch_drift":next(x for x in bad["packages"] if x["name"]=="torch")["version"]="2.14.1"
            elif fault=="missing_local":bad["packages"].remove(next(x for x in bad["packages"] if x["name"]=="sympy"))
            elif fault=="new_local":bad["packages"].append(pkg("extra","1.0"))
            elif fault=="wrong_cpu":bad["cpu_reference"]["reference_matrix"]=[[1]]
            elif fault=="nccl_false":bad["cpu_reference"]["nccl_compiled"]=False
            elif fault=="gpu_true":bad["cpu_reference"]["gpu_execution"]=True
            elif fault=="system_pip":next(x for x in bad["packages"] if x["name"]=="pip")["origin"]="/usr/lib/python3/dist-packages/pip-26.3.1.dist-info"
            elif fault=="old_filelock":next(x for x in bad["packages"] if x["name"]=="filelock")["version"]="4.2.1"
            elif fault=="missing_pillow":bad["packages"].remove(next(x for x in bad["packages"] if x["name"]=="pillow"))
            else:next(x for x in bad["packages"] if x["name"]=="setuptools")["version"]="81.0.0"
            with self.subTest(fault=fault),self.assertRaises(ValueError):validate_final(bad,b)

    def test_exact_repair_lock_and_filelock_previous_candidate_rejected(self):
        check_lock()
        self.assertEqual(LOCK["filelock"]["version"],"4.6.1")
        self.assertEqual(LOCK["filelock"]["sha256"],"0f1ee9110f1af1516e3261b747b6b0e37329f441130399837c305e1d1344a091")
        self.assertEqual(LOCK["filelock"]["file"],"filelock-4.6.1-py3-none-any.whl")
        self.assertEqual(validate_final(final(),base())["filelock"],"4.6.1")
        self.assertIn("pillow",LOCK) # no omission to hide unresolved advisory

    def test_offline_context_cli_and_tamper(self):
        self.assertEqual(plan()["base_image"],BASE);self.assertEqual(plan()["base_config"],CONFIG);self.assertFalse(plan()["gpu_validated"])
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"context"
            r=subprocess.run([sys.executable,str(ROOT/"ci_distributed_hardened.py"),"prepare","--output",str(p)],capture_output=True,text=True,timeout=15)
            self.assertEqual(r.returncode,0,r.stderr);self.assertFalse(json.loads(r.stdout)["build_ready"])
            self.assertEqual(verify_context(p)["plan"],plan())
            with self.assertRaises(ValueError):verify_context(p,True)
            (p/"distributed_apt_guard.py").write_text("tampered")
            with self.assertRaises(ValueError):verify_context(p)

    def test_evaluation_marker_blocks_both_runtime_entrypoints_before_gpu(self):
        from distributed_runtime import enforce_runtime_review,run_node,rank_execute
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);marker=d/"distributed-evaluation-only"
            with patch("distributed_runtime.__file__",str(d/"distributed_runtime.py")):
                enforce_runtime_review()
                marker.write_text("PRIVATE_CPU_EVALUATION_ONLY\n");marker.chmod(0o444)
                with patch("distributed_runtime.checked",side_effect=AssertionError("must block before reading plan")):
                    with self.assertRaisesRegex(ValueError,"evaluation-only"):run_node(None,None,None,None)
                    with self.assertRaisesRegex(ValueError,"evaluation-only"):rank_execute(None,None,None,None)
                marker.unlink();marker.symlink_to(d/"missing")
                with self.assertRaisesRegex(ValueError,"evaluation-only"):enforce_runtime_review()

    def test_cleanup_requires_explicit_hosted_context_and_space(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);info={"Size":10}
            with patch.dict(os.environ,{"GITHUB_ACTIONS":"false","RUNNER_ENVIRONMENT":"self-hosted"}):
                with self.assertRaises(ValueError):scan_cleanup(p,p,[],{},"sha256:"+"a"*64,info,p,True)
            with patch("ci_distributed_hardened.disk_free",return_value=1):
                with self.assertRaises(ValueError):scan_cleanup(p,p,[],{},"sha256:"+"a"*64,info,p,False)
            self.assertFalse(json.loads((p/"disk-gate.json").read_text())["passed"])
if __name__=="__main__":unittest.main()

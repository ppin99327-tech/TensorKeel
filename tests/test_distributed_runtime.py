import copy,json,os,subprocess,sys,tempfile,time,unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from test_rdma_fabric import scenario,put
from distributed_runtime import plan,checked,reserve,reserved,release,render,evidence,gpu_roster,validate_local,rank_environment,SCHEMA,sha

ROOT=Path(__file__).resolve().parents[1]

def fixture(n=2,per=2,transport="infiniband",source="operator_independent_linux",name="group"):
    a,b,c,r=scenario(n,per,transport="infiniband" if transport=="tcp" else transport,source=source)
    r["transport"]=transport
    if transport!="tcp":r["rdma_resource"]="rdma.example.com/hca"
    kn={"items":[{"metadata":{"name":f"n{i}","labels":{"kubernetes.io/hostname":f"host-{i}"}},"status":{"allocatable":{"nvidia.com/gpu":str(per),"rdma.example.com/hca":"1"},"conditions":[{"type":"Ready","status":"True"}]}} for i in range(n)]}
    return {"inventories":a,"approvals":b,"slots":c,"request":r,"kubernetes_nodes":kn,"deployment":{"name":name,"namespace":"gpu-lab","image":"example.invalid/runner@sha256:"+"1"*64,"rendezvous_ip":"10.96.1.20","rendezvous_port":29500,"node_interfaces":{f"n{i}":{"socket_interface":"eth0","gid_index":0 if transport=="rocev2" else None} for i in range(n)},"elements":64,"iterations":2,"timeout_seconds":60,"mode":"kubernetes"}}

class TestDistributed(unittest.TestCase):
    def test_plan_1_8_128_and_invalid_transport(self):
        for n,per,t in ((1,1,"tcp"),(1,8,"tcp"),(16,8,"infiniband")):
            x=plan(fixture(n,per,t,source="synthetic_fixture"))
            p=checked(x);self.assertEqual(p["world_size"],n*per);self.assertEqual(len(p["nodes"]),n);self.assertFalse(x["gpu_execution_verified"])
        with self.assertRaises(ValueError):plan(fixture(2,2,"tcp"))
        s=fixture();s["deployment"]["rendezvous_ip"]="8.8.8.8"
        with self.assertRaises(ValueError):plan(s)
        s=fixture();s["approvals"][1]["fabric_id"]="different"
        with self.assertRaises(ValueError):plan(s)

    def test_actual_cli_and_manifest(self):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);s=fixture();(d/"scenario.json").write_text(json.dumps(s))
            def cli(*args):
                result=subprocess.run([sys.executable,str(ROOT/"distributed_runtime.py"),*args],capture_output=True,text=True,timeout=10)
                self.assertEqual(result.returncode,0,result.stderr);return json.loads(result.stdout)
            p=cli("plan","--scenario",str(d/"scenario.json"),"--output",str(d/"plan.json"))
            cli("reserve","--scenario",str(d/"scenario.json"),"--plan",str(d/"plan.json"),"--db",str(d/"state.db"))
            m=cli("render","--plan",str(d/"plan.json"),"--db",str(d/"state.db"),"--output",str(d/"list.json"))
            jobs=[x for x in m["items"] if x["kind"]=="Job"];self.assertEqual(len(jobs),2)
            for j in jobs:
                pod=j["spec"]["template"]["spec"];c=pod["containers"][0]
                self.assertEqual(c["resources"]["limits"]["nvidia.com/gpu"],"2");self.assertEqual(c["resources"]["limits"]["rdma.example.com/hca"],"1")
                self.assertEqual(j["spec"]["backoffLimit"],0);self.assertFalse(pod["automountServiceAccountToken"]);self.assertFalse(c["securityContext"]["allowPrivilegeEscalation"])
            self.assertEqual(next(x for x in m["items"] if x["kind"]=="Service")["spec"]["clusterIP"],"10.96.1.20")
            cli("release","--plan",str(d/"plan.json"),"--db",str(d/"state.db"),"--confirm","all-rank-processes-and-pods-stopped")
            with self.assertRaises(ValueError):render(d/"state.db",p)

    def test_atomic_reservations_and_no_expiry_release(self):
        with tempfile.TemporaryDirectory() as td:
            db=Path(td)/"state.db";s=fixture();t=copy.deepcopy(s);t["deployment"]["name"]="group-b"
            pairs=[(plan(s),s),(plan(t),t)]
            def go(pair):
                try:reserve(db,*pair);return True
                except ValueError:return False
            with ThreadPoolExecutor(max_workers=2) as pool:out=list(pool.map(go,pairs))
            self.assertEqual(sum(out),1);winner=pairs[out.index(True)][0];loser=pairs[out.index(False)]
            with self.assertRaises(ValueError):release(db,winner,"not-stopped")
            with self.assertRaises(ValueError):reserve(db,*loser)
            release(db,winner,"all-rank-processes-and-pods-stopped");reserve(db,*loser)
            x=fixture(source="synthetic_fixture")
            with self.assertRaises(ValueError):reserve(db,plan(x),x)
            x=copy.deepcopy(loser[0]);x["plan"]["world_size"]=1;x["plan_sha256"]=sha(x["plan"])
            with self.assertRaises(ValueError):reserved(db,x)

    def test_local_device_and_roce_fixture(self):
        e=plan(fixture(2,2,"rocev2"));p=checked(e);n=p["nodes"][0]
        rows="\n".join(x["gpu_uuid"]+", Disabled" for x in n["ranks"])
        def run(*a,**kw):return subprocess.CompletedProcess(a,0,rows,"")
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);q=d/"class/infiniband/mlx5_0/ports/1"
            for k,v in {"state":"4: ACTIVE","phys_state":"5: LinkUp","gid_attrs/types/0":"RoCE v2","gid_attrs/ndevs/0":"eth0","gids/0":"fe80::1"}.items():put(q/k,v)
            put(d/"class/net/eth0/operstate","up");validate_local(p,n,d,run)
            put(q/"gid_attrs/types/0","IB/RoCE v1")
            with self.assertRaises(ValueError):validate_local(p,n,d,run)
            self.assertEqual(gpu_roster(run),{x["gpu_uuid"] for x in n["ranks"]})
            env=rank_environment(p,n,n["ranks"][0],d/"log")
            self.assertEqual(env["NCCL_NET"],"IB");self.assertEqual(env["NCCL_IB_HCA"],"=mlx5_0:1");self.assertEqual(env["NCCL_IB_GID_INDEX"],"0")
            with self.assertRaises(ValueError):gpu_roster(lambda *a,**k:subprocess.CompletedProcess(a,0,rows.replace("Disabled","Enabled"),""))

    def test_evidence_does_not_claim_physical_attestation(self):
        e=plan(fixture());p=checked(e);reports=[]
        for n in p["nodes"]:
            rr=[]
            for r in n["ranks"]:
                rr.append({**r,"schema":SCHEMA,"node":n["node"],"plan_sha256":e["plan_sha256"],"scope":"LOCAL_REAL_EXECUTION_OPERATOR_EVIDENCE","backend":"nccl","elements":64,"iterations":2,"expected":10,"verified_bytes":512,"elapsed_seconds":1,"nccl_version":"fixture","torch_version":"fixture","cuda_version":"fixture","gpu_model":"fixture","net_ib_channel_observed":True,"socket_channel_observed":False,"log_sha256":"0"*64,"gpudirect_verified":False})
            reports.append({"schema":SCHEMA,"node":n["node"],"plan_sha256":e["plan_sha256"],"ranks":rr})
        x=evidence(e,reports);self.assertTrue(x["rank_report_consistency_passed"]);self.assertFalse(x["gpu_execution_independently_verified"]);self.assertFalse(x["gpudirect_verified"])
        reports[1]["ranks"][0]["socket_channel_observed"]=True
        with self.assertRaises(ValueError):evidence(e,reports)
        with self.assertRaises(ValueError):evidence(e,reports[:1])

if __name__=="__main__":unittest.main()

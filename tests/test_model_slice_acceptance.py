import copy
import time
import unittest
import uuid
import threading
from model_slice_acceptance import qualify,execute
from software_slices import parse_layout


def fixture(n=1, slices=2, mixed=True):
    plan={"parents":[]}
    inv={"source":"synthetic_fixture","nodes":[]}
    summary={"workers":[],"tenants":[]}
    for i in range(n):
        wid=f"w{i}";node=f"node{i}";gpu=f"GPU-{uuid.UUID(int=i+1)}"
        raw=dict(device_total_mib=40960,reserve_mib=8192,slices=[])
        models={}
        for j in range(slices):
            model=f"model-{j}" if mixed else "llm"
            models[model]=dict(model_manifest_sha256=f"{j:064x}",kv_bytes_per_token=65536,max_context=256,tokenizer_subpath="tok")
            s=dict(id=f"s{j}",tenant=f"t{i}-{j}",memory_mib=4096,model_mib=2000,kv_mib=1024,workspace_mib=512,max_jobs=1,max_units=2048)
            if mixed:s["profile"]=model
            raw["slices"].append(s)
            summary["tenants"].append({"tenant":s["tenant"],"quota":{"profiles":[model],"software_slice_only":True,"trust_domain":"test"}})
        if mixed:raw["models"]=models
        else:raw.update(models["llm"])
        layout=parse_layout(raw,"vllm")
        plan["parents"].append(dict(worker=wid,gpu_uuid=gpu,profile="llm",slice_count=slices,layout_sha256=layout.digest,
                                     tenant_token_envs={p.tenant:"GF_ACCEPT_T"+str(i)+"_"+str(j) for j,p in enumerate(layout.slices)}))
        g=dict(uuid=gpu,model="NVIDIA A100",driver="550.1",mig="Disabled",total_mib=40960)
        inv["nodes"].append(dict(node=node,observed_at=time.time(),gpus=[g]))
        summary["workers"].append(dict(id=wid,node=node,physical_id=gpu,profile="llm",backend="vllm",state="ready",hardware_slice=False,
                                       block_reason=None,trust_domain="test",software_slice_layout=layout.raw(),software_slice_layout_sha256=layout.digest,
                                       telemetry={**g,"software_slice_status":{s.id:dict(state="cold",generation=0,last_error=None) for s in layout.slices}},
                                       telemetry_age_s=1))
    return plan,inv,summary


class Acceptance(unittest.TestCase):
    def test_scale_and_heterogeneous_profiles(self):
        for n in (1,2,8,16,32,64,128):
            p,i,s=fixture(n,4)
            r=qualify(p,i,s)
            self.assertEqual(len(r["parents"]),n)
            self.assertEqual({part["profile"] for part in r["parents"][-1]["parts"]},{"model-0","model-1","model-2","model-3"})
            self.assertEqual(r["scope"],"SYNTHETIC_FIXTURE")
            self.assertFalse(r["physical_gpu_attested"])

    def test_legacy_and_malformed_evidence(self):
        p,i,s=fixture(mixed=False)
        self.assertEqual(qualify(p,i,s)["parents"][0]["parts"][0]["profile"],"llm")
        bad=copy.deepcopy(i);bad["nodes"][0]["observed_at"]-=1000
        with self.assertRaises(ValueError):qualify(p,bad,s)
        bad=copy.deepcopy(s);bad["workers"][0]["telemetry"]["uuid"]=str(uuid.uuid4())
        with self.assertRaises(ValueError):qualify(p,i,bad)
        bad=copy.deepcopy(s);bad["workers"][0]["telemetry"]["software_slice_status"]["s0"]["state"]="failed"
        with self.assertRaises(ValueError):qualify(p,i,bad)
        bad=copy.deepcopy(s);bad["workers"].append({**bad["workers"][0],"id":"w-other"})
        with self.assertRaises(ValueError):qualify(p,i,bad)
        with self.assertRaises(ValueError):execute(p,i,None,"admin",None,confirmed=True)

    def test_mocked_live_protocol_and_receipts(self):
        # Entire transport is an in-memory fixture. It cannot establish real hardware.
        p,i,s=fixture()
        i["source"]="operator_independent_nvidia_smi"
        tokens={"GF_ACCEPT_T0_0":"token-0-"+"a"*20,"GF_ACCEPT_T0_1":"token-1-"+"b"*20}
        tenants={tokens[f"GF_ACCEPT_T0_{j}"]:f"t0-{j}" for j in range(2)}
        admin="admin-"+"a"*20; jobs={};idem={};lock=threading.Lock()
        def transport(token,path,deadline,data=None,key=None,expected=200):
            with lock:
                if path=="/admin/summary":
                    self.assertEqual(token,admin)
                    return copy.deepcopy(s)
                if path=="/admin/worker-completions":return {"day":1,"completed":{"w0":len(jobs)}}
                owner=tenants[token]
                if path=="/v1/usage":
                    return {"tenant":owner,"quota":next(x["quota"] for x in s["tenants"] if x["tenant"]==owner),"today":[]}
                if path=="/v1/jobs":
                    self.assertEqual(expected,202)
                    self.assertFalse(data["payload"]["stream"])
                    if key in idem:return {"id":idem[key]}
                    jid=str(uuid.uuid4());idem[key]=jid
                    jobs[jid]=(owner,data["profile"])
                    slice_id="s"+owner[-1]
                    s["workers"][0]["telemetry"]["software_slice_status"][slice_id].update(state="ready",generation=1)
                    return {"id":jid}
                jid=path.split("/")[-1];o,profile=jobs[jid]
                if o!=owner:
                    self.assertEqual(expected,404);return {}
                return {"id":jid,"profile":profile,"status":"succeeded","result":{"text":"hello","usage":{"completion_tokens":2},"timing":{"wall_s":1,"ttft_s":None}}}
        with self.assertRaises(ValueError):execute(p,i,transport,admin,tokens.get)
        result=execute(p,i,transport,admin,tokens.get,confirmed=True)
        self.assertTrue(result["acceptance_passed"])
        self.assertFalse(result["physical_gpu_attested"])
        self.assertEqual(result["successful_receipts"],2)
        self.assertEqual(result["same_parent_cross_tenant_denials"],2)
        self.assertEqual(result["worker_completion_deltas"],{"w0":2})
        self.assertEqual(result["goodput"]["confirmed_good_requests"],2)


if __name__=="__main__":unittest.main()

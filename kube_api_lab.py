"""Actual isolated Kubernetes API + etcd, Helm lifecycle and CNPG CRD schema.

Uses fresh local loopback-only processes and a new kubeconfig, never an existing
cluster, and does NOT start kubelet, container runtime, scheduler or operator.
"""
import argparse,collections,json,os,socket,subprocess,sys,tempfile,time
from pathlib import Path
ROOT=Path(__file__).resolve().parent

def port():
    with socket.socket() as s:s.bind(("127.0.0.1",0));return s.getsockname()[1]
def run(helm,kubectl,apiserver,etcd,cnpg=None,work_dir=None):
    helm,kubectl,apiserver,etcd=(str(Path(p).resolve()) for p in (helm,kubectl,apiserver,etcd))
    with tempfile.TemporaryDirectory(prefix="gf-kube-api-",dir=work_dir) as d:
        root=Path(d);os.chmod(root,0o700);processes=[];logs=[]
        p_api,p_etcd,p_peer=port(),port(),port()
        if len({p_api,p_etcd,p_peer})!=3:raise RuntimeError("local port collision")
        def call(args,timeout=35,check=True,payload=None):
            r=subprocess.run([str(x) for x in args],cwd=ROOT,capture_output=True,text=True,timeout=timeout,input=json.dumps(payload) if payload is not None else None)
            if check and r.returncode:raise RuntimeError("command failed: "+str(args[0])+" "+str(args[1])+"\n"+(r.stderr+r.stdout)[-2400:])
            return r
        def openssl(*args):call(["openssl",*args])
        ca=root/"ca.crt";cak=root/"ca.key";crt=root/"server.crt";key=root/"server.key";client=root/"client.crt";clientkey=root/"client.key"
        openssl("req","-x509","-newkey","rsa:2048","-nodes","-keyout",cak,"-out",ca,"-days","1","-subj","/CN=gf-local-ca")
        openssl("req","-newkey","rsa:2048","-nodes","-keyout",key,"-out",root/"server.csr","-subj","/CN=localhost")
        (root/"server.ext").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n")
        openssl("x509","-req","-in",root/"server.csr","-CA",ca,"-CAkey",cak,"-CAcreateserial","-out",crt,"-days","1","-extfile",root/"server.ext")
        openssl("req","-newkey","rsa:2048","-nodes","-keyout",clientkey,"-out",root/"client.csr","-subj","/CN=gf-lab-admin/O=system:masters")
        (root/"client.ext").write_text("extendedKeyUsage=clientAuth\n")
        openssl("x509","-req","-in",root/"client.csr","-CA",ca,"-CAkey",cak,"-CAserial",root/"ca.srl","-out",client,"-days","1","-extfile",root/"client.ext")
        openssl("genpkey","-algorithm","RSA","-pkeyopt","rsa_keygen_bits:2048","-out",root/"sa.key")
        openssl("pkey","-in",root/"sa.key","-pubout","-out",root/"sa.pub")
        kcfg=root/"kubeconfig.json"
        kcfg.write_text(json.dumps({"apiVersion":"v1","kind":"Config","clusters":[{"name":"isolated","cluster":{"server":f"https://127.0.0.1:{p_api}","certificate-authority":str(ca)}}],"users":[{"name":"local-admin","user":{"client-certificate":str(client),"client-key":str(clientkey)}}],"contexts":[{"name":"isolated","context":{"cluster":"isolated","user":"local-admin"}}],"current-context":"isolated"}));os.chmod(kcfg,0o600)
        def launch(name,args):
            log=open(root/(name+".log"),"w+");logs.append(log)
            p=subprocess.Popen([str(x) for x in args],stdout=log,stderr=log,cwd=root);processes.append((p,log));return p
        def k(*args,**kwargs):return call([kubectl,"--kubeconfig",kcfg,*args],**kwargs)
        def h(*args,**kwargs):return call([helm,"--kubeconfig",kcfg,*args],**kwargs)
        def wait_ready():
            end=time.monotonic()+50
            while time.monotonic()<end:
                for p,l in processes:
                    if p.poll() is not None:l.seek(0);raise RuntimeError("local test process exited: "+l.read()[-4000:])
                r=k("get","--raw=/readyz","--request-timeout=2s",check=False,timeout=4)
                if r.returncode==0 and r.stdout.strip()=="ok":return
                time.sleep(.3)
            raise RuntimeError("local API server not ready")
        try:
            eurl=f"http://127.0.0.1:{p_etcd}";peer=f"http://127.0.0.1:{p_peer}"
            launch("etcd",[etcd,"--name","gf","--data-dir",root/"etcd","--listen-client-urls",eurl,"--advertise-client-urls",eurl,"--listen-peer-urls",peer,"--initial-advertise-peer-urls",peer,"--initial-cluster","gf="+peer])
            launch("api",[apiserver,"--bind-address=127.0.0.1","--advertise-address=127.0.0.1",f"--secure-port={p_api}",f"--etcd-servers={eurl}","--service-cluster-ip-range=10.96.0.0/16","--authorization-mode=RBAC","--anonymous-auth=false",f"--client-ca-file={ca}",f"--tls-cert-file={crt}",f"--tls-private-key-file={key}",f"--service-account-signing-key-file={root/'sa.key'}",f"--service-account-key-file={root/'sa.pub'}","--service-account-issuer=https://kubernetes.default.svc"])
            wait_ready()
            k("create","namespace","gf-ci");k("create","namespace","gpu-fabric")
            cfg=json.loads((ROOT/"cluster.example.json").read_text())
            from deploy.helm_values import render
            vals=root/"values.json";vals.write_text(json.dumps(render(cfg,"gf-ci","gpu-fabric:fixture-v1","gf-fixture")))
            chart=ROOT/"charts/gpu-fabric"
            lint=h("lint",chart,"-n","gf-ci","-f",vals).stdout
            assert "0 chart(s) failed" in lint
            wrong=h("template","gf",chart,"-n","wrong","-f",vals,check=False);assert wrong.returncode!=0
            rendered=root/"rendered.yaml";rendered.write_text(h("template","gf",chart,"-n","gf-ci","-f",vals).stdout)
            dry=k("apply","--dry-run=server","--validate=strict","-f",rendered).stdout
            h("install","gf",chart,"-n","gf-ci","-f",vals,"--timeout","30s")
            def image():
                return json.loads(k("-n","gf-ci","get","deployment","gf-hub","-o","json").stdout)["spec"]["template"]["spec"]["containers"][0]["image"]
            assert image()=="gpu-fabric:fixture-v1"
            vals2=root/"values2.json";vals2.write_text(json.dumps(render(cfg,"gf-ci","gpu-fabric:fixture-v2","gf-fixture")))
            h("upgrade","gf",chart,"-n","gf-ci","-f",vals2,"--timeout","30s");assert image()=="gpu-fabric:fixture-v2"
            h("rollback","gf","1","-n","gf-ci","--timeout","30s");assert image()=="gpu-fabric:fixture-v1"
            hist=json.loads(h("history","gf","-n","gf-ci","-o","json").stdout)
            assert len(hist)==3
            # 128 fixture manifests are dry-run only, never stored/installed.
            simulation=json.loads((ROOT/"deploy/ha.128.simulation.json").read_text())
            assert json.loads(next(x for x in simulation["items"] if x["kind"]=="ConfigMap")["data"]["config.json"])["simulation_only"] is True
            crd_validated=False
            if cnpg:
                import yaml
                docs=yaml.safe_load_all(Path(cnpg).read_text())
                crd=next(x for x in docs if x and x.get("kind")=="CustomResourceDefinition" and x["metadata"]["name"]=="clusters.postgresql.cnpg.io")
                crdf=root/"crd.json";crdf.write_text(json.dumps(crd))
                k("apply","--server-side","-f",crdf,timeout=60)
                k("wait","--for=condition=Established","crd/clusters.postgresql.cnpg.io","--timeout=40s",timeout=45)
                crd_validated=True
            checked=[x for x in simulation["items"] if crd_validated or x["kind"]!="Cluster"]
            simf=root/"sim.json";simf.write_text(json.dumps({"apiVersion":"v1","kind":"List","items":checked}))
            k("apply","--dry-run=server","--validate=strict","-f",simf,timeout=120)
            worker_count=sum(x["kind"]=="Deployment" and x["metadata"]["name"]!="gf-hub" for x in checked)
            assert worker_count==128
            assert not json.loads(k("-n","gpu-fabric","get","deployment","-o","json").stdout)["items"]
            # 0.38 heterogeneous slices: validate the actual generated worker
            # and Hub mount/argument schemas on a real API server, without
            # starting a GPU Pod or storing any of these manifests.
            k("create","namespace","gf-model-ci")
            layout=json.loads((ROOT/"deploy/software-slices.heterogeneous-layout.example.json").read_text())
            model_profiles={}
            for alias,contract in layout["models"].items():
                mount="/models/"+alias;model=mount+"/weights"
                model_profiles[alias]={"model":model,"tokenizer_path":model if contract["tokenizer_subpath"]=="." else model+"/"+contract["tokenizer_subpath"],
                    "model_mount_path":mount,"model_claim":alias+"-fixture","model_manifest_path":mount+"/manifest.json",
                    "model_manifest_sha256":contract["model_manifest_sha256"],"kv_bytes_per_token":contract["kv_bytes_per_token"],"max_context":contract["max_context"]}
            model_cfg={"admin_token_env":"GF_ADMIN",
                "tenants":{part["tenant"]:{"token_env":"GF_TENANT_"+str(i),"weight":1,"max_pending":8,"max_bytes":10**9,"daily_units":100000,
                    "profiles":[part["profile"]],"software_slice_only":True} for i,part in enumerate(layout["slices"])},
                "workers":{"parent":{"token_env":"GF_WORKER","node":"fixture-node","physical_id":"GPU-00000000-0000-0000-0000-000000000001",
                    "profile":layout["slices"][0]["profile"],"backend":"vllm","batch_size":8,"batch_bytes":10**9,"software_slices":layout}},
                "inference_profiles":model_profiles,"transport_security":{"tls_secret":"fixture-tls","worker_ca_secret":"fixture-ca","hub_credentials_secret":"fixture-credentials"}}
            model_values=render(model_cfg,"gf-model-ci","gpu-fabric:fixture-v2","fixture-worker-token","gpu-fabric:fixture-vllm")
            model_vals=root/"model-values.json";model_vals.write_text(json.dumps(model_values))
            assert "0 chart(s) failed" in h("lint",chart,"-n","gf-model-ci","-f",model_vals).stdout
            model_rendered=root/"model-rendered.yaml";model_rendered.write_text(h("template","gf-model",chart,"-n","gf-model-ci","-f",model_vals).stdout)
            model_dry=k("apply","--dry-run=server","--validate=strict","-f",model_rendered).stdout
            worker=next(o for o in model_values["objects"] if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-parent")["spec"]["template"]["spec"]["containers"][0]
            assert worker["resources"]["requests"]["nvidia.com/gpu"]==worker["resources"]["limits"]["nvidia.com/gpu"]==1
            assert "--model-profile-config" in worker["args"]
            assert all(v["readOnly"] for v in worker["volumeMounts"] if v["mountPath"].startswith("/models/"))
            assert not json.loads(k("-n","gf-model-ci","get","deployment","-o","json").stdout)["items"]
            h("uninstall","gf","-n","gf-ci","--timeout","30s")
            assert not json.loads(k("-n","gf-ci","get","deployment","-o","json").stdout)["items"]
            from p0_kube_acceptance import run as p0_acceptance,group_run
            p0=p0_acceptance(k,call,kubectl,kcfg)
            distributed=group_run(k,call,kubectl,kcfg)
            return {"p0_serving":p0,"p1_distributed":distributed,"scope":"actual isolated Kubernetes API/etcd and Helm state changes; no kubelet/scheduler/runtime/operator/pods; 128 synthetic worker resource server dry-run only","kubernetes":json.loads(k("version","-o","json").stdout)["serverVersion"]["gitVersion"],"helm":h("version","--short").stdout.strip(),"helm_lint":True,"wrong_namespace_rejected":True,"cpu_server_dryrun_resources":len([x for x in dry.splitlines() if "dry run" in x]),"helm_install_upgrade_rollback_uninstall":True,"helm_revisions":len(hist),"simulation_resources_dryrun":len(checked),"simulation_worker_deployments_dryrun":worker_count,"cnpg_cluster_crd_schema_checked":crd_validated,"no_simulation_deployments_persisted":True,"heterogeneous_model_server_dryrun_resources":len([x for x in model_dry.splitlines() if "dry run" in x]),"heterogeneous_model_profile_count":len(model_profiles),"heterogeneous_whole_gpu_request":1,"no_heterogeneous_deployments_persisted":True}
        finally:
            for p,l in reversed(processes):
                if p.poll() is None:p.terminate()
                try:p.wait(8)
                except subprocess.TimeoutExpired:p.kill();p.wait()
            for l in logs:l.close()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for x in ("helm","kubectl","apiserver","etcd"):p.add_argument("--"+x,required=True)
    p.add_argument("--cnpg");p.add_argument("--work-dir");p.add_argument("--confirm-local-disposable",action="store_true");a=p.parse_args()
    if not a.confirm_local_disposable:p.error("explicit isolated local test confirmation required")
    print(json.dumps(run(a.helm,a.kubectl,a.apiserver,a.etcd,a.cnpg,a.work_dir),indent=2))

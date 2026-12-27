"""Render cluster resources for app-layer pool; static enrollment, no cluster writes."""
import argparse,json
from pathlib import PurePosixPath
if __package__:from .network_policy import strict_policies
else:from network_policy import strict_policies
def make_pool(ns,image,config,secret,worker_image=None,postgres=False):
    worker_image=worker_image or image
    policy=config.get("license_policy") or {}
    commercial=policy.get("mode")=="commercial"
    strict=strict_policies(ns,config,postgres)
    transport=config.get("transport_security")
    tls=bool(commercial or transport)
    if transport is not None:
        from re import fullmatch
        if not isinstance(transport,dict) or set(transport)!={"tls_secret","worker_ca_secret","hub_credentials_secret"} or any(not isinstance(v,str) or len(v)>253 or not fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?",v) for v in transport.values()) or len(set(transport.values()))!=3:
            raise ValueError("transport_security requires three distinct existing Secret names")
        if secret in transport.values():raise ValueError("worker token Secret must be distinct from TLS and Hub credentials")
        if commercial and any(transport[k]!=policy.get(k) for k in ("tls_secret","worker_ca_secret")):raise ValueError("transport and commercial TLS Secret mismatch")
    if strict and not transport:raise ValueError("strict policy requires HTTPS and projected Hub credentials")
    tls_source=transport if transport else policy

    if commercial:
        import re
        image_ref=lambda v: isinstance(v,str) and bool(re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}",v))
        if not image_ref(image) or not image_ref(worker_image) or image!=policy.get("hub_image") or worker_image!=policy.get("worker_image"):raise ValueError("commercial images must match immutable reviewed digests")
        if not policy.get("tls_secret") or not policy.get("worker_ca_secret"):raise ValueError("commercial deployment requires TLS Secret and separate CA-only worker Secret")
        if not policy.get("review_secret") or not policy.get("evidence_claim"):raise ValueError("commercial deployment requires review Secret and prepopulated read-only SBOM evidence PVC")
        if any(w.get("runtime_image")!=worker_image for w in config["workers"].values()):raise ValueError("worker runtime/image configuration mismatch")
    def md(n):return {"name":n,"namespace":ns}
    base={"runAsNonRoot":True,"runAsUser":1000,"seccompProfile":{"type":"RuntimeDefault"}}
    sec={"allowPrivilegeEscalation":False,"capabilities":{"drop":["ALL"]}}
    envnames=[config["admin_token_env"]]+([config["metrics_token_env"]] if config.get("metrics_token_env") else [])+[v["token_env"] for v in config["tenants"].values() if v.get("token_env")]+[v["token_env"] for v in config.get("tenant_keys",{}).values()]+[v["token_env"] for v in config.get("operator_keys",{}).values()]+[v["token_env"] for v in config.get("hardware_observers",{}).values()]+[v["token_env"] for v in config["workers"].values()]
    store=config.get("result_storage") or {}
    if store.get("kind")=="s3":envnames+=store.get("credential_envs",[])
    def ev(names):return [{"name":k,"valueFrom":{"secretKeyRef":{"name":secret,"key":k}}} for k in names]
    def deployment(n,container,pod,labels):
        return {"apiVersion":"apps/v1","kind":"Deployment","metadata":md(n),"spec":{"replicas":1,"strategy":{"type":"Recreate"},"selector":{"matchLabels":labels},"template":{"metadata":{"labels":labels},"spec":{"automountServiceAccountToken":False,"securityContext":base,"terminationGracePeriodSeconds":45 if n=="gf-hub" else 430,"containers":[container],**pod}}}}
    hub_label={"app":"gf-hub"}
    hub={"name":"hub","image":image,"command":["python3","/app/gateway.py"],"args":["--config","/config/config.json","--db","/data/hub.db","--host","0.0.0.0","--port","8090","--private-network"],"ports":[{"containerPort":8090,"name":"http"}],"env":ev(envnames),"securityContext":sec,"volumeMounts":[{"name":"config","mountPath":"/config","readOnly":True},{"name":"data","mountPath":"/data"}],"resources":{"requests":{"cpu":"250m","memory":"128Mi"},"limits":{"cpu":"2","memory":"1Gi"}}}
    objs=[{"apiVersion":"v1","kind":"ConfigMap","metadata":md("gf-config"),"data":{"config.json":json.dumps(config)}},{"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":md("gf-ledger"),"spec":{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"8Gi"}}}},
          deployment("gf-hub",hub,{"securityContext":{**base,"fsGroup":1000},"volumes":[{"name":"config","configMap":{"name":"gf-config"}},{"name":"data","persistentVolumeClaim":{"claimName":"gf-ledger"}}]},hub_label),
          {"apiVersion":"v1","kind":"Service","metadata":md("gf-hub"),"spec":{"type":"ClusterIP","selector":hub_label,"ports":[{"name":"http","port":8090,"targetPort":"http"}]}}]
    if commercial:
        # Trusted reviewer materials supplied separately; no signing keys in image.
        if any(not str(policy.get(k,"")).startswith("/compliance/") or ".." in PurePosixPath(policy[k]).parts for k in ("manifest_path","signature_path","public_key_path")):raise ValueError("review files must be under /compliance")
        hubpod=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
        hubpod["spec"]["template"]["spec"]["volumes"].append({"name":"commercial-review","secret":{"secretName":policy["review_secret"]}})
        hub["volumeMounts"].append({"name":"commercial-review","mountPath":"/compliance","readOnly":True})
        if any(not str(policy.get(k,"")).startswith("/compliance-evidence/") or ".." in PurePosixPath(policy[k]).parts for k in ("hub_sbom_path","worker_sbom_path")):raise ValueError("SBOM files must be on evidence PVC")
        hubpod["spec"]["template"]["spec"]["volumes"].append({"name":"release-evidence","persistentVolumeClaim":{"claimName":policy["evidence_claim"],"readOnly":True}})
        hub["volumeMounts"].append({"name":"release-evidence","mountPath":"/compliance-evidence","readOnly":True})
        hub["args"].append("--commercial")
    if tls:
        hubpod=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
        hubpod["spec"]["template"]["spec"]["volumes"].append({"name":"hub-tls","secret":{"secretName":tls_source["tls_secret"],"defaultMode":288,"items":[{"key":"tls.crt","path":"tls.crt"},{"key":"tls.key","path":"tls.key"}]}})
        hub["volumeMounts"].append({"name":"hub-tls","mountPath":"/hub-tls","readOnly":True})
        hub["args"]=[a for a in hub["args"] if a!="--private-network"]+["--tls-cert","/hub-tls/tls.crt","--tls-key","/hub-tls/tls.key"]
    if transport:
        hubpod=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
        hubpod["spec"]["template"]["spec"]["volumes"].append({"name":"hub-credentials","secret":{"secretName":transport["hub_credentials_secret"],"defaultMode":288,"items":[{"key":"credentials.json","path":"credentials.json"}]}})
        hub["volumeMounts"].append({"name":"hub-credentials","mountPath":"/hub-credentials","readOnly":True})
        # Do not leave a stale copy of auth credentials in the Hub environment.
        hub["env"]=ev(store.get("credential_envs",[]) if store.get("kind")=="s3" else [])
        hub["args"]+=["--credential-file","/hub-credentials/credentials.json"]
    scheme="HTTPS" if tls else "HTTP"
    hub["readinessProbe"]={"httpGet":{"path":"/readyz","port":"http","scheme":scheme},"timeoutSeconds":10,"periodSeconds":10}
    hub["livenessProbe"]={"httpGet":{"path":"/healthz","port":"http","scheme":scheme},"timeoutSeconds":3,"periodSeconds":10}
    # Existing shared RWX/NFS/CephFS claim for immutable application objects.
    if store.get("kind")=="posix":
        if not store.get("claim") or not str(store.get("root","")).startswith("/") or store["root"]=="/data":raise ValueError("result storage requires separate existing shared PVC and absolute mount")
        hubpod=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
        hubpod["spec"]["template"]["spec"]["volumes"].append({"name":"result-store","persistentVolumeClaim":{"claimName":store["claim"]}})
        hub["volumeMounts"].append({"name":"result-store","mountPath":store["root"]})
    hubpod=next(o for o in objs if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
    if store.get("kind")=="s3" and (store.get("ca_file") or store.get("ca_secret")):
        if store.get("ca_file")!="/s3-ca/ca.crt" or not store.get("ca_secret"):raise ValueError("S3 private CA requires explicit CA-only Secret at /s3-ca/ca.crt")
        hubpod["spec"]["template"]["spec"]["volumes"].append({"name":"s3-ca","secret":{"secretName":store["ca_secret"],"items":[{"key":"ca.crt","path":"ca.crt"}]}})
        hub["volumeMounts"].append({"name":"s3-ca","mountPath":"/s3-ca","readOnly":True})
    model_mounts={};model_volumes={}
    # Hub mounts all reviewed model PVCs, even when workers use distinct
    # subsets. A nested mount could silently obscure another model tree,
    # app code, credentials, result storage, or private slice socket paths.
    def overlap(a,b):return a.is_relative_to(b) or b.is_relative_to(a)
    reserved_mounts=[PurePosixPath(x) for x in (
        "/app","/config","/data","/hub-tls","/hub-credentials","/hub-ca",
        "/slice-layout","/slice-models","/compliance","/compliance-evidence",
        "/s3-ca","/tmp","/usr","/bin","/sbin","/lib","/lib64","/etc",
        "/proc","/sys","/dev","/run","/root","/home","/opt","/var")]
    if store.get("kind")=="posix":reserved_mounts.append(PurePosixPath(store["root"]))
    for alias,p in config.get("inference_profiles",{}).items():
        mount=PurePosixPath(p.get("model_mount_path",""));claim=p.get("model_claim")
        if not mount.is_absolute() or str(mount)=="/" or ".." in mount.parts or not claim:raise ValueError("explicit existing read-only model PVC and absolute mount required")
        if any(overlap(mount,other) for other in reserved_mounts):raise ValueError("model PVC mount overlaps application or runtime path")
        if any(mount!=other and overlap(mount,other) for other in map(PurePosixPath,model_mounts)):raise ValueError("overlapping model PVC mount roots on Hub")
        for key in ("model","tokenizer_path"):
            path=PurePosixPath(p[key])
            if not path.is_absolute() or ".." in path.parts or not path.is_relative_to(mount):raise ValueError("model and tokenizer must be local under approved PVC")
        if str(mount) in model_mounts and model_mounts[str(mount)]!=claim:raise ValueError("conflicting model PVC mount")
        model_mounts[str(mount)]=claim
        if (str(mount),claim) not in model_volumes:
            vname="model-"+str(len(model_volumes));vol={"name":vname,"persistentVolumeClaim":{"claimName":claim,"readOnly":True}};vm={"name":vname,"mountPath":str(mount),"readOnly":True}
            model_volumes[str(mount),claim]=(vol,vm);hubpod["spec"]["template"]["spec"]["volumes"].append(vol);hub["volumeMounts"].append(vm)
    for name,w in config["workers"].items():
        backend=w["backend"]
        req={"cpu":"250m","memory":"256Mi"};lim={"cpu":"2","memory":"2Gi"};pod={}
        args=["--hub",f"http://gf-hub.{ns}.svc:8090","--backend",backend,"--token-env",w["token_env"],"--private-test-http"]
        if backend=="cpu":args.extend(["--demo-id",w["physical_id"]])
        elif backend in ("cuda","vllm"):
            req["nvidia.com/gpu"]=lim["nvidia.com/gpu"]=1
            pod["nodeSelector"]={"kubernetes.io/hostname":w["node"],"nvidia.com/gpu.sharing-strategy":"none","nvidia.com/mig.strategy":"none"}
        else:raise ValueError("unsupported backend")
        container={"name":"worker","image":worker_image,"command":["python3","/app/worker.py"],"args":args,"env":ev([w["token_env"]]),"securityContext":sec,"resources":{"requests":req,"limits":lim}}
        if w.get("software_slices") is not None:
            if commercial or backend not in ("cpu","cuda","vllm") or (backend!="vllm" and w["profile"]!="matmul") or (backend in ("cuda","vllm") and not tls):
                raise ValueError("software slices are experimental trusted application workers; CUDA requires TLS")
            # Each Pod gets only its own public layout (not the Hub's token
            # config). Hub and executor independently parse and digest check.
            import hashlib
            layout_json=json.dumps(w["software_slices"],sort_keys=True)
            configmap="gf-slices-"+hashlib.sha256((name+":"+layout_json).encode()).hexdigest()[:20]
            objs.append({"apiVersion":"v1","kind":"ConfigMap","metadata":md(configmap),"immutable":True,"data":{"layout.json":layout_json}})
            pod.setdefault("volumes",[]).append({"name":"slice-layout","configMap":{"name":configmap}})
            container.setdefault("volumeMounts",[]).append({"name":"slice-layout","mountPath":"/slice-layout","readOnly":True})
            container["args"]+=["--slice-layout","/slice-layout/layout.json"]
            if backend=="cuda":
                count=len(w["software_slices"].get("slices",[]))
                if not 1<=count<=16:raise ValueError("invalid CUDA slice count")
                # Conservative host-process resource plan, not measured sizing.
                # Operator must qualify on its exact runtime and workload.
                container["resources"]["requests"].update({"cpu":str(count),"memory":str(512+2048*count)+"Mi"})
                container["resources"]["limits"].update({"cpu":str(2*count),"memory":str(1024+4096*count)+"Mi"})
        if backend=="vllm":
            heterogeneous=w.get("software_slices") is not None and "models" in w["software_slices"]
            if heterogeneous:
                import re,hashlib
                contracts=w["software_slices"]["models"]
                if not isinstance(contracts,dict) or not contracts or set(contracts)!={x.get("profile") for x in w["software_slices"]["slices"]} or w["profile"] not in contracts:
                    raise ValueError("heterogeneous model slice profile map required")
                profile_configs={};mounted=set();mounts=set()
                for alias,contract in sorted(contracts.items()):
                    p=config.get("inference_profiles",{}).get(alias)
                    if not p or not isinstance(contract,dict):raise ValueError("slice references missing inference profile")
                    mount=PurePosixPath(p["model_mount_path"]);model=PurePosixPath(p["model"]);tokenizer=PurePosixPath(p["tokenizer_path"])
                    mm=p.get("model_manifest_path");mh=p.get("model_manifest_sha256")
                    if (not isinstance(mm,str) or not PurePosixPath(mm).is_absolute() or ".." in PurePosixPath(mm).parts or not PurePosixPath(mm).is_relative_to(mount) or PurePosixPath(mm).is_relative_to(model)
                        or not isinstance(mh,str) or not re.fullmatch("[0-9a-f]{64}",mh)
                        or not tokenizer.is_relative_to(model)
                        or contract.get("model_manifest_sha256")!=mh or contract.get("kv_bytes_per_token")!=p["kv_bytes_per_token"] or contract.get("max_context")!=p.get("max_context",4096)
                        or contract.get("tokenizer_subpath")!=tokenizer.relative_to(model).as_posix()):
                        raise ValueError("heterogeneous slice model/tokenizer/manifest contract mismatch")
                    if mount not in mounts and any(mount.is_relative_to(x) or x.is_relative_to(mount) for x in mounts):raise ValueError("overlapping heterogeneous model mount roots")
                    mounts.add(mount)
                    vol,vm=model_volumes[str(mount),p["model_claim"]]
                    if vol["name"] not in mounted:
                        mounted.add(vol["name"]);pod.setdefault("volumes",[]).append(vol);container.setdefault("volumeMounts",[]).append(vm)
                    profile_configs[alias]={"model":str(model),"manifest":mm,"tokenizer":str(tokenizer)}
                data=json.dumps(profile_configs,sort_keys=True)
                configmap="gf-models-"+hashlib.sha256((name+":"+data).encode()).hexdigest()[:20]
                objs.append({"apiVersion":"v1","kind":"ConfigMap","metadata":md(configmap),"immutable":True,"data":{"profiles.json":data}})
                pod.setdefault("volumes",[]).append({"name":"slice-models","configMap":{"name":configmap}})
                container.setdefault("volumeMounts",[]).append({"name":"slice-models","mountPath":"/slice-models","readOnly":True})
                container["command"]=["python3","/app/worker.py"]
                # Existing slice-layout flag was installed by the common branch.
                container["args"]+=["--model-profile-config","/slice-models/profiles.json"]
            else:
                p=config.get("inference_profiles",{}).get(w["profile"])
                if not p:raise ValueError("vLLM profile configuration required")
                vol,vm=model_volumes[str(PurePosixPath(p["model_mount_path"])),p["model_claim"]]
                pod.setdefault("volumes",[]).append(vol);container.setdefault("volumeMounts",[]).append(vm)
                container["command"]=["python3","/app/supervise_vllm.py"]
                container["args"]=["--hub",f"http://gf-hub.{ns}.svc:8090","--token-env",w["token_env"],"--private-test-http","--model",p["model"],"--tokenizer-path",p["tokenizer_path"],"--kv-bytes",str(p["kv_bytes_per_token"]),"--max-context",str(p.get("max_context",4096))]
                if w.get("software_slices") is not None:
                    import re
                    mm=p.get("model_manifest_path");mh=p.get("model_manifest_sha256")
                    if not isinstance(mm,str) or not PurePosixPath(mm).is_absolute() or not PurePosixPath(mm).is_relative_to(PurePosixPath(p["model_mount_path"])) or PurePosixPath(mm).is_relative_to(PurePosixPath(p["model"])) or not isinstance(mh,str) or not re.fullmatch("[0-9a-f]{64}",mh) or w["software_slices"].get("model_manifest_sha256")!=mh:
                        raise ValueError("model slice requires reviewed manifest and matching layout")
                    container["command"]=["python3","/app/worker.py"]
                    container["args"]+=["--backend","vllm","--slice-layout","/slice-layout/layout.json","--model-manifest",mm,"--expected-manifest-sha256",mh]
                if commercial:
                    mm=p.get("model_manifest_path");mh=p.get("model_manifest_sha256")
                    import re
                    if not isinstance(mm,str) or not PurePosixPath(mm).is_relative_to(PurePosixPath(p["model_mount_path"])) or PurePosixPath(mm).is_relative_to(PurePosixPath(p["model"])) or not isinstance(mh,str) or not re.fullmatch("[0-9a-f]{64}",mh):raise ValueError("model manifest must be outside model tree on reviewed mount")
                    container["args"]+=["--model-manifest",mm,"--expected-manifest-sha256",mh]
            container["resources"]["requests"].update({"cpu":"2","memory":"8Gi"})
            container["resources"]["limits"].update({"cpu":"8","memory":"32Gi"})
            if w.get("software_slices") is not None:
                count=len(w["software_slices"].get("slices",[]))
                if not 1<=count<=16:raise ValueError("invalid vLLM slice count")
                container["resources"]["requests"].update({"cpu":str(2*count),"memory":str(2+8*count)+"Gi"})
                container["resources"]["limits"].update({"cpu":str(8*count),"memory":str(4+16*count)+"Gi"})
        if tls:
            container["args"]=[a.replace("http://gf-hub.","https://gf-hub.") for a in container["args"] if a!="--private-test-http"]+["--ca-file","/hub-ca/ca.crt"]
            pod.setdefault("volumes",[]).append({"name":"hub-ca","secret":{"secretName":tls_source["worker_ca_secret"],"items":[{"key":"ca.crt","path":"ca.crt"}]}})
            container.setdefault("volumeMounts",[]).append({"name":"hub-ca","mountPath":"/hub-ca","readOnly":True})
        objs.append(deployment("gf-"+name,container,pod,{"app":"gf-worker","worker":name}))
    if strict:objs.extend(strict)
    else:objs.append({"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":md("gf-hub-private"),"spec":{"podSelector":{"matchLabels":hub_label},"policyTypes":["Ingress"],"ingress":[{"from":[{"podSelector":{"matchLabels":{"app":"gf-worker"}}},{"namespaceSelector":{"matchLabels":{"gpu-fabric.io/approved-client":"true"}}}],"ports":[{"protocol":"TCP","port":8090}]}]}})
    return {"apiVersion":"v1","kind":"List","items":objs}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--namespace",required=True);p.add_argument("--image",required=True);p.add_argument("--config",required=True);p.add_argument("--secret",required=True);a=p.parse_args()
    print(json.dumps(make_pool(a.namespace,a.image,json.load(open(a.config)),a.secret),indent=2))

"""Generate a private Kubernetes whole-card application service. Does not deploy."""
import argparse,json
from pathlib import Path
def manifests(namespace,image,mode,secret,model_image=None,model_claim=None,model_path="/models/model",kv_bytes=131072):
    def meta(name):return {"name":name,"namespace":namespace}
    cfg=json.loads((Path(__file__).parent.parent/"config.example.json").read_text())
    if mode=="vllm":
        if not model_image or not model_claim:raise ValueError("model engine image and local model PVC required")
        for q in cfg.values():q.update(max_pending_bytes=2*1024**3,max_job_bytes=1024**3,daily_units=50000)
    mounts=[{"name":"config","mountPath":"/config","readOnly":True},{"name":"data","mountPath":"/data"}]
    vols=[{"name":"config","configMap":{"name":"gpu-fabric-policy"}},{"name":"data","persistentVolumeClaim":{"claimName":"gpu-fabric-ledger"}}]
    sec={"allowPrivilegeEscalation":False,"capabilities":{"drop":["ALL"]},"runAsNonRoot":True,"runAsUser":1000}
    limits={"cpu":"4","memory":"8Gi"};req={"cpu":"500m","memory":"1Gi"}
    args=["--backend",mode,"--config","/config/tenants.json","--db","/data/jobs.db","--host","0.0.0.0","--allow-private-network"]
    if mode=="cuda":limits["nvidia.com/gpu"]=req["nvidia.com/gpu"]=1
    c={"name":"broker","image":image,"args":args,"env":[{"name":q["token_env"],"valueFrom":{"secretKeyRef":{"name":secret,"key":q["token_env"]}}} for q in cfg.values()],"ports":[{"name":"http","containerPort":8080}],"readinessProbe":{"httpGet":{"path":"/readyz","port":"http"}},"resources":{"requests":req,"limits":limits},"volumeMounts":mounts,"securityContext":sec}
    containers=[c]
    if mode=="vllm":
        vols.append({"name":"model","persistentVolumeClaim":{"claimName":model_claim,"readOnly":True}})
        mounts.append({"name":"model","mountPath":"/models","readOnly":True})
        args.extend(["--model",model_path,"--tokenizer-path",model_path,"--kv-bytes-per-token",str(kv_bytes),"--batch-bytes",str(2*1024**3)])
        containers.append({"name":"inference-engine","image":model_image,"command":["vllm","serve",model_path,"--host","127.0.0.1","--port","8000","--gpu-memory-utilization","0.8","--max-model-len","4096","--max-num-seqs","16","--generation-config","vllm"],"volumeMounts":[{"name":"model","mountPath":"/models","readOnly":True}],"resources":{"requests":{"nvidia.com/gpu":1,"cpu":"2","memory":"8Gi"},"limits":{"nvidia.com/gpu":1,"cpu":"8","memory":"32Gi"}},"securityContext":sec})
    labels={"app":"gpu-fabric-application"}
    # Full-card nodes only; no software/hardware partition mode is enabled by this application.
    pod={"automountServiceAccountToken":False,"securityContext":{"runAsNonRoot":True,"runAsUser":1000,"fsGroup":1000,"seccompProfile":{"type":"RuntimeDefault"}},"containers":containers,"volumes":vols,"nodeSelector":{"nvidia.com/gpu.sharing-strategy":"none","nvidia.com/mig.strategy":"none"}}
    return {"apiVersion":"v1","kind":"List","items":[
       {"apiVersion":"v1","kind":"ConfigMap","metadata":meta("gpu-fabric-policy"),"data":{"tenants.json":json.dumps(cfg)}},
       {"apiVersion":"v1","kind":"PersistentVolumeClaim","metadata":meta("gpu-fabric-ledger"),"spec":{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"4Gi"}}}},
       {"apiVersion":"apps/v1","kind":"Deployment","metadata":meta("gpu-fabric-application"),"spec":{"replicas":1,"strategy":{"type":"Recreate"},"selector":{"matchLabels":labels},"template":{"metadata":{"labels":labels},"spec":pod}}},
       {"apiVersion":"v1","kind":"Service","metadata":meta("gpu-fabric-application"),"spec":{"type":"ClusterIP","selector":labels,"ports":[{"name":"http","port":8080,"targetPort":"http"}]}},
       {"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":meta("gpu-fabric-private"),"spec":{"podSelector":{"matchLabels":labels},"policyTypes":["Ingress"],"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"gpu-fabric.io/approved-client":"true"}}}],"ports":[{"protocol":"TCP","port":8080}]}]}}
    ]}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--namespace",required=True);p.add_argument("--image",required=True);p.add_argument("--mode",choices=["cuda","vllm"],required=True);p.add_argument("--secret",required=True);p.add_argument("--model-image");p.add_argument("--model-claim");p.add_argument("--model-path",default="/models/model");p.add_argument("--kv-bytes",type=int,default=131072);a=p.parse_args();print(json.dumps(manifests(a.namespace,a.image,a.mode,a.secret,a.model_image,a.model_claim,a.model_path,a.kv_bytes),indent=2))

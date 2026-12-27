"""Render stateless three-replica Hub + optional CNPG 1.28+ HA Postgres; no cluster changes."""
import argparse,json
if __package__:from .pool import make_pool
else:from pool import make_pool
def ha_pool(ns,hub_image,worker_image,config,secret,pg_secret,include_cnpg=False,storage_class=None,pg_image=None,pg_reuse_seconds=0):
    if type(pg_reuse_seconds) is not int or not 0<=pg_reuse_seconds<=120:raise ValueError("PostgreSQL reuse seconds must be 0..120")
    items=make_pool(ns,hub_image,config,secret,worker_image=worker_image,postgres=True)["items"]
    # Remove the 0.5 single SQLite PVC: Hub replicas are stateless and require shared relational primary.
    items=[o for o in items if o["kind"]!="PersistentVolumeClaim"]
    pod=next(o for o in items if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub")
    spec=pod["spec"];spec["replicas"]=3;spec["strategy"]={"type":"RollingUpdate","rollingUpdate":{"maxSurge":1,"maxUnavailable":1}}
    ps=spec["template"]["spec"];ps["volumes"]=[v for v in ps["volumes"] if v["name"]!="data"]
    c=ps["containers"][0];c["volumeMounts"]=[v for v in c["volumeMounts"] if v["name"]!="data"]
    c["args"]=[a for a in c["args"] if a not in ("--db","/data/hub.db")]+["--postgres-env","GPU_FABRIC_PG_DSN"]
    if pg_reuse_seconds:c["args"]+=["--pg-reuse-seconds",str(pg_reuse_seconds)]
    # Commercial configuration defaults to no replay until separately approved.
    if (config.get("license_policy") or {}).get("mode")!="commercial":c["args"]+=["--retry-pure-matmul","1"]
    c["env"]+=[{"name":"GPU_FABRIC_PG_DSN","valueFrom":{"secretKeyRef":{"name":pg_secret,"key":"dsn"}}}]
    c["readinessProbe"]={"httpGet":{"path":"/readyz","port":"http","scheme":"HTTPS" if "--tls-cert" in c["args"] else "HTTP"},"timeoutSeconds":10,"periodSeconds":10,"failureThreshold":2}
    c["livenessProbe"]={"httpGet":{"path":"/healthz","port":"http","scheme":"HTTPS" if "--tls-cert" in c["args"] else "HTTP"},"timeoutSeconds":3,"periodSeconds":10}
    ps["affinity"]={"podAntiAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":[{"labelSelector":{"matchLabels":{"app":"gf-hub"}},"topologyKey":"kubernetes.io/hostname"}]}}
    ps["topologySpreadConstraints"]=[{"maxSkew":1,"topologyKey":"kubernetes.io/hostname","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"gf-hub"}}}]
    for o in items:
        if o["kind"]=="Deployment" and o["metadata"]["name"]!="gf-hub":o["spec"]["template"]["spec"]["containers"][0]["image"]=worker_image
    items.append({"apiVersion":"policy/v1","kind":"PodDisruptionBudget","metadata":{"name":"gf-hub-pdb","namespace":ns},"spec":{"minAvailable":2,"selector":{"matchLabels":{"app":"gf-hub"}}}})
    if include_cnpg:
        if not storage_class:raise ValueError("storage class required; choose resilient storage across three nodes")
        conf={"instances":3,"storage":{"size":"32Gi","storageClass":storage_class},"affinity":{"enablePodAntiAffinity":True,"podAntiAffinityType":"required","topologyKey":"kubernetes.io/hostname"},"bootstrap":{"initdb":{"database":"gpu_fabric","owner":"gpu_fabric"}},"postgresql":{"synchronous":{"method":"any","number":1,"dataDurability":"required","failoverQuorum":True}}}
        if pg_image:conf["imageName"]=pg_image
        items.insert(0,{"apiVersion":"postgresql.cnpg.io/v1","kind":"Cluster","metadata":{"name":"gf-postgres","namespace":ns},"spec":conf})
    return {"apiVersion":"v1","kind":"List","items":items}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--namespace",required=True);p.add_argument("--hub-image",required=True);p.add_argument("--worker-image",required=True);p.add_argument("--config",required=True);p.add_argument("--secret",required=True);p.add_argument("--pg-secret",required=True);p.add_argument("--include-cnpg",action="store_true");p.add_argument("--storage-class");p.add_argument("--pg-image");p.add_argument("--pg-reuse-seconds",type=int,default=0);a=p.parse_args()
    with open(a.config) as f:c=json.load(f)
    print(json.dumps(ha_pool(a.namespace,a.hub_image,a.worker_image,c,a.secret,a.pg_secret,a.include_cnpg,a.storage_class,a.pg_image,a.pg_reuse_seconds),indent=2))

"""Actual isolated Kind/Calico network policies and Secret-volume credential rotation.
This lab creates only fixed disposable namespaces on an explicit kind-gf-net-ci context.
Never run on a customer cluster.
"""
import argparse,json,os,secrets,socket,subprocess,tempfile,time
from pathlib import Path
from deploy.ha import ha_pool
ROOT=Path(__file__).resolve().parent
CONTROL="gf-net-ci-control-plane"; WORKER="gf-net-ci-worker"
NS="gf-net"; CLIENT="gf-clients"; MON="gf-monitor"; DATA="gf-data"; BAD="gf-untrusted"
IMAGE="gpu-fabric:net-ci"
PGIMAGE="postgres:17.12@sha256:6114b760ee2297b648beb51c25a7beb32c5096e4a7c20d9f74191a58f6206934"
BASE=f"https://gf-hub.{NS}.svc:8090"
def run():
    def k(*args,input=None,check=True,timeout=90):
        return subprocess.run(["kubectl","--context","kind-gf-net-ci",*args],input=input,text=True,capture_output=True,check=check,timeout=timeout)
    assert subprocess.check_output(["kubectl","config","current-context"],text=True).strip()=="kind-gf-net-ci"
    assert k("get","namespace",NS,check=False).returncode!=0,"isolated namespace exists"
    nodes=json.loads(k("get","nodes","-o","json").stdout)["items"]
    assert {n["metadata"]["name"] for n in nodes}=={CONTROL,WORKER},"exact disposable two-node Kind cluster required"
    def apply(obj):k("apply","-f","-",input=json.dumps(obj))
    def pod(ns,name,labels,cmd,vol=False,node=WORKER):
        c={"name":"probe","image":IMAGE,"imagePullPolicy":"Never","command":["python3","-c",cmd],"securityContext":{"allowPrivilegeEscalation":False,"capabilities":{"drop":["ALL"]}}}
        spec={"nodeSelector":{"kubernetes.io/hostname":node},"automountServiceAccountToken":False,"restartPolicy":"Never","securityContext":{"runAsUser":1000,"runAsNonRoot":True,"fsGroup":1000,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[c]}
        if vol:
            spec["volumes"]=[{"name":"ca","secret":{"secretName":"fixture-ca"}}];c["volumeMounts"]=[{"name":"ca","mountPath":"/ca","readOnly":True}]
        apply({"apiVersion":"v1","kind":"Pod","metadata":{"name":name,"namespace":ns,"labels":labels},"spec":spec})
    def wait_pod(ns,name):k("-n",ns,"wait","--for=condition=Ready","pod/"+name,"--timeout=120s",timeout=130)
    def secret(ns,name,values):
        import base64
        b={key:base64.b64encode(val if isinstance(val,bytes) else val.encode()).decode() for key,val in values.items()}
        apply({"apiVersion":"v1","kind":"Secret","type":"Opaque","metadata":{"name":name,"namespace":ns},"data":b})
    def service(ns,name,labels,port):
        apply({"apiVersion":"v1","kind":"Service","metadata":{"name":name,"namespace":ns},"spec":{"selector":labels,"ports":[{"port":port,"targetPort":port}]}})
    def execpod(ns,name,code,arg,timeout=20):
        r=k("-n",ns,"exec","-i",name,"--","python3","-c",code,input=json.dumps(arg),timeout=timeout)
        return json.loads(r.stdout)
    REQUEST='''import sys,json,ssl,urllib.request,urllib.error
v=json.load(sys.stdin);ctx=ssl.create_default_context(cafile="/ca/ca.crt") if v.get("trust",True) else ssl.create_default_context()
h={"Authorization":"Bearer "+v.get("token","")}
if "body" in v:h["Content-Type"]="application/json";h["Idempotency-Key"]=v.get("idem","fixture-job")
try:
 r=urllib.request.urlopen(urllib.request.Request(v["url"],headers=h,data=json.dumps(v["body"]).encode() if "body" in v else None),timeout=3,context=ctx)
 d=r.read().decode();print(json.dumps({"status":r.status,"body":d}))
except urllib.error.HTTPError as e:print(json.dumps({"status":e.code}))
except Exception as e:print(json.dumps({"status":0,"error":type(e).__name__}))
'''
    TCP='''import socket,json,sys
v=json.load(sys.stdin)
try:
 with socket.create_connection((v["host"],v["port"]),timeout=2):print(json.dumps({"reachable":True}))
except OSError:print(json.dumps({"reachable":False}))
'''
    DNS='''import socket,sys,json
v=json.load(sys.stdin);print(json.dumps({"address":socket.gethostbyname(v["host"])}))
'''
    checks=[]
    def ok(name,truth):
        if not truth:raise RuntimeError("network lab check failed: "+name)
        checks.append(name);print("GF_NET_CHECK "+name,flush=True)
    def wait(condition,name,limit=45):
        until=time.monotonic()+limit
        while time.monotonic()<until:
            try:
                if condition():ok(name,True);return
            except (subprocess.CalledProcessError,ValueError,KeyError):pass
            time.sleep(2)
        raise RuntimeError("network lab timeout: "+name)
    for ns in (NS,CLIENT,MON,DATA,BAD):k("create","namespace",ns)
    # No live credentials; every secret independently generated for this run.
    tokens={n:secrets.token_hex(32) for n in ("ADMIN_TOKEN","RESEARCH_TOKEN","INFERENCE_TOKEN","WORKER_A_TOKEN","WORKER_B_TOKEN","METRICS_TOKEN")}
    pgpw=secrets.token_hex(24)
    with tempfile.TemporaryDirectory() as td:
        t=Path(td);cert=t/"cert.pem";key=t/"key.pem"
        subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj",f"/CN=gf-hub.{NS}.svc","-addext",f"subjectAltName=DNS:gf-hub.{NS}.svc","-keyout",str(key),"-out",str(cert)],check=True,capture_output=True)
        secret(NS,"hub-tls",{"tls.crt":cert.read_bytes(),"tls.key":key.read_bytes()})
        for ns in (NS,CLIENT,MON,BAD):secret(ns,"fixture-ca",{"ca.crt":cert.read_bytes()})
        secret(NS,"hub-auth",{"credentials.json":json.dumps(tokens)})
        secret(NS,"worker-tokens",{k:v for k,v in tokens.items() if k.startswith("WORKER_")})
        secret(NS,"pg-dsn",{"dsn":f"postgresql://gfci:{pgpw}@postgres.{DATA}.svc:5432/gfci"})
        secret(DATA,"pg-auth",{"password":pgpw})
        labels={"role":"postgres"}
        apply({"apiVersion":"v1","kind":"Pod","metadata":{"name":"postgres","namespace":DATA,"labels":labels},"spec":{"nodeSelector":{"kubernetes.io/hostname":WORKER},"automountServiceAccountToken":False,"containers":[{"name":"pg","image":PGIMAGE,"env":[{"name":"POSTGRES_USER","value":"gfci"},{"name":"POSTGRES_DB","value":"gfci"},{"name":"POSTGRES_PASSWORD","valueFrom":{"secretKeyRef":{"name":"pg-auth","key":"password"}}}],"readinessProbe":{"exec":{"command":["pg_isready","-U","gfci","-d","gfci"]},"periodSeconds":2}}]}})
        service(DATA,"postgres",labels,5432)
        wait_pod(DATA,"postgres")
        c=json.loads((ROOT/"cluster.example.json").read_text())
        c["metrics_token_env"]="METRICS_TOKEN"
        c["network_policy"]={"mode":"strict","clients":[{"namespace":CLIENT,"labels":{"role":"client"}},{"namespace":MON,"labels":{"role":"prometheus"}}],"dns":{"namespace":"kube-system","labels":{"k8s-app":"kube-dns"}},"postgres":[{"namespace":DATA,"labels":labels,"port":5432}]}
        c["transport_security"]={"tls_secret":"hub-tls","worker_ca_secret":"fixture-ca","hub_credentials_secret":"hub-auth"}
        # Same generated strict production policy, but one Hub in this lab
        # rather than three replicas. Real three-Hub HA is a separate acceptance.
        obj=ha_pool(NS,IMAGE,IMAGE,c,"worker-tokens","pg-dsn")
        for o in obj["items"]:
            if o["kind"]=="PodDisruptionBudget":continue
            if o["kind"]=="Deployment":
                ps=o["spec"]["template"]["spec"]
                ps["containers"][0]["imagePullPolicy"]="Never"
                ps["nodeSelector"]={"kubernetes.io/hostname":CONTROL if o["metadata"]["name"]=="gf-hub" else WORKER}
                if o["metadata"]["name"]=="gf-hub":
                    o["spec"]["replicas"]=1;ps.pop("affinity",None);ps.pop("topologySpreadConstraints",None)
            apply(o)
        for name in ("gf-hub","gf-worker-a","gf-worker-b"):
            k("-n",NS,"rollout","status","deployment/"+name,"--timeout=120s",timeout=130)
        sleeper="import time;time.sleep(1000)"
        for ns,name,role in ((CLIENT,"approved","client"),(CLIENT,"wrong-label","wrong"),(MON,"monitor","prometheus"),(BAD,"forged-client","client"),(NS,"same-ns-other","other")):
            pod(ns,name,{"role":role},sleeper,True,node=CONTROL if ns==NS else WORKER);wait_pod(ns,name)
        pod(BAD,"rogue",{"role":"rogue"},"import http.server;http.server.ThreadingHTTPServer(('0.0.0.0',8088),http.server.SimpleHTTPRequestHandler).serve_forever()")
        wait_pod(BAD,"rogue");service(BAD,"rogue",{"role":"rogue"},8088)
        hubpod=json.loads(k("-n",NS,"get","pod","-l","app=gf-hub","-o","json").stdout)["items"][0]["metadata"]["name"]
        workerpod=json.loads(k("-n",NS,"get","pod","-l","worker=worker-a","-o","json").stdout)["items"][0]["metadata"]["name"]
        def node_of(ns,name):
            return json.loads(k("-n",ns,"get","pod",name,"-o","json").stdout)["spec"]["nodeName"]
        ok("hub_and_worker_on_distinct_kind_nodes",node_of(NS,hubpod)==CONTROL and node_of(NS,workerpod)==WORKER)
        ok("policy_positive_negative_and_database_cross_node",
           all(node_of(ns,name)==WORKER for ns,name in ((CLIENT,"approved"),(CLIENT,"wrong-label"),(BAD,"forged-client"),(DATA,"postgres"),(BAD,"rogue")))
           and node_of(NS,"same-ns-other")==CONTROL)
        def req(ns,name,path,token,body=None,trust=True,idem="fixture-job"):
            x={"url":BASE+path,"token":token,"trust":trust,"idem":idem}
            if body is not None:x["body"]=body
            return execpod(ns,name,REQUEST,x)
        def reach(ns,name,host,port):
            return execpod(ns,name,TCP,{"host":host,"port":port})["reachable"]
        client=lambda path,token,**kw:req(CLIENT,"approved",path,token,**kw)
        # Repeated positive calls guarantee policies and target are live.
        wait(lambda:client("/readyz",tokens["ADMIN_TOKEN"])["status"]==200,"approved_tls_client_to_hub")
        def workers_ready():
            workers=json.loads(client("/admin/summary",tokens["ADMIN_TOKEN"])["body"])["workers"]
            return len(workers)==2 and all(w["state"]=="ready" for w in workers)
        wait(workers_ready,"real_cpu_workers_registered_via_tls")
        ok("untrusted_ca_rejected",client("/readyz",tokens["ADMIN_TOKEN"],trust=False)["status"]==0)
        ok("monitor_metrics_scope_only",req(MON,"monitor","/admin/metrics",tokens["METRICS_TOKEN"])["status"]==200 and req(MON,"monitor","/admin/summary",tokens["METRICS_TOKEN"])["status"]==403)
        hub_ip=json.loads(k("-n",NS,"get","pod",hubpod,"-o","json").stdout)["status"]["podIP"]
        pg_ip=json.loads(k("-n",DATA,"get","pod","postgres","-o","json").stdout)["status"]["podIP"]
        rogue_ip=json.loads(k("-n",BAD,"get","pod","rogue","-o","json").stdout)["status"]["podIP"]
        ok("approved_tcp_baseline",reach(CLIENT,"approved",hub_ip,8090))
        for ns,name,label in ((CLIENT,"wrong-label","wrong_pod_label_denied"),(BAD,"forged-client","forged_label_wrong_namespace_denied"),(NS,"same-ns-other","other_same_namespace_pod_denied")):
            ok(label,not reach(ns,name,hub_ip,8090))
        ok("worker_can_resolve_dns",bool(execpod(NS,workerpod,DNS,{"host":f"gf-hub.{NS}.svc"})["address"]))
        ok("hub_can_reach_real_pg",reach(NS,hubpod,pg_ip,5432))
        ok("worker_cannot_reach_pg",not reach(NS,workerpod,pg_ip,5432) and not reach(NS,workerpod,f"postgres.{DATA}.svc",5432))
        ok("rogue_endpoint_live",reach(BAD,"forged-client",rogue_ip,8088))
        ok("hub_cannot_reach_unlisted_endpoint",not reach(NS,hubpod,rogue_ip,8088))
        ok("worker_cannot_reach_unlisted_endpoint",not reach(NS,workerpod,rogue_ip,8088))
        body={"profile":"matmul","payload":{"op":"matmul","a":[[2]],"b":[[3]]}}
        result=client("/v1/jobs",tokens["RESEARCH_TOKEN"],body=body);assert result["status"]==202
        j=json.loads(result["body"])["id"]
        wait(lambda:json.loads(client("/v1/jobs/"+j,tokens["RESEARCH_TOKEN"])["body"]).get("result")==[[6]],"real_job_result_and_pg_receipt")
        old=tokens["METRICS_TOKEN"];tokens["METRICS_TOKEN"]=secrets.token_hex(32)
        before=json.loads(k("-n",NS,"get","pod",hubpod,"-o","json").stdout)
        secret(NS,"hub-auth",{"credentials.json":json.dumps(tokens)})
        wait(lambda:req(MON,"monitor","/admin/metrics",old)["status"]==401 and req(MON,"monitor","/admin/metrics",tokens["METRICS_TOKEN"])["status"]==200,"kubelet_projected_secret_rotation_without_restart",limit=150)
        after=json.loads(k("-n",NS,"get","pod",hubpod,"-o","json").stdout)
        ok("same_hub_uid_and_restart_count",before["metadata"]["uid"]==after["metadata"]["uid"] and before["status"]["containerStatuses"][0]["restartCount"]==after["status"]["containerStatuses"][0]["restartCount"])
        ok("after_rotation_job_receipt_preserved",json.loads(client("/v1/jobs/"+j,tokens["RESEARCH_TOKEN"])["body"])["result"]==[[6]])
    print(json.dumps({"scope":"real two-node Kind Calico cross-node and same-node network policy, TLS and projected Secret; actual PG and two CPU workers; one hosted VM, no physical GPU or production site","passed":len(checks),"checks":checks},indent=2))
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--confirm-disposable-kind",required=True,action="store_true");p.parse_args();run()

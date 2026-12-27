"""Versioned desired-state lifecycle for dedicated NVIDIA whole-GPU model engines.

Manifest generation and status are read-only. Kubernetes changes require explicit
context, namespace, reviewed dedicated pool and plan digest, and one drain wave at a time.
"""
import argparse
import copy
import hashlib
import ipaddress
import json
import re
import subprocess
from pathlib import PurePosixPath

SCHEMA="gf-serving-service-v1"
STATE="gf-serving-history-v1"
MAX_REPLICAS=128
MAX_HISTORY=128
RUNTIME_CONTRACT="gf-serving-image-v1"
ENGINES={"vllm","sglang","llama_cpp"}
DNS=re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")
FQDN=re.compile(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?\Z")
HASH=re.compile(r"[0-9a-f]{64}\Z")
IMAGE=re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,254}@sha256:[0-9a-f]{64}\Z")
CONTEXT=re.compile(r"[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}\Z")
KEY=re.compile(r"[A-Za-z0-9._-]{1,253}\Z")
LABEL="gpu-fabric.io/serving-service"
WORKER="gpu-fabric.io/replica"
REVISION="gpu-fabric.io/runtime-sha256"
SPEC_REV="gpu-fabric.io/spec-sha256"
# Fixed reviewed verifier code, never operator-supplied script. The serving image
# must provide Python 3; model files are mounted read-only.
VERIFY_CODE = """import hashlib,json,os,sys,stat
from pathlib import Path
root=Path(sys.argv[1]); manifest=Path(sys.argv[2]); expected=sys.argv[3]
assert root.is_dir() and not root.is_symlink() and not manifest.is_symlink() and manifest.is_file()
assert manifest.stat().st_size<=16*1024*1024
data=manifest.read_bytes(); assert hashlib.sha256(data).hexdigest()==expected
m=json.loads(data); assert m['schema']=='gpu-fabric-model-manifest-v1'
files=m['files']; assert 0<len(files)<=10000
seen={}
for base,dirs,names in os.walk(root,followlinks=False):
 for n in dirs: assert not (Path(base)/n).is_symlink()
 for n in names:
  p=Path(base)/n; assert not p.is_symlink() and p.is_file()
  key=p.relative_to(root).as_posix(); assert key in files
  record=files[key]; assert p.stat().st_size==record['bytes']
  h=hashlib.sha256()
  with p.open('rb') as f:
   for block in iter(lambda:f.read(1024*1024),b''): h.update(block)
  assert h.hexdigest()==record['sha256']; seen[key]=True
assert set(seen)==set(files)
"""


def need(ok,message):
    if not ok:raise ValueError(message)


def sha(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()).hexdigest()


def valid(value,pattern,message):
    need(isinstance(value,str) and bool(pattern.fullmatch(value)),message)
    return value


def integer(v,lo,hi,label):
    need(type(v) is int and lo<=v<=hi,label)
    return v


def keys(v, expected,label):
    need(type(v) is dict and set(v)==set(expected),"invalid "+label+" fields")


def private_cluster_ip(value):
    need(isinstance(value,str) and "%" not in value,"literal private ClusterIP required")
    try:ip=ipaddress.ip_address(value)
    except ValueError:raise ValueError("literal private ClusterIP required") from None
    private=any(ip in ipaddress.ip_network(n) for n in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16","fc00::/7"))
    need(private and value==str(ip),"canonical RFC1918/ULA ClusterIP required")
    return value


def static_cluster_fields(slot):
    if "cluster_ip" not in slot:return {}
    ip=private_cluster_ip(slot["cluster_ip"])
    family="IPv4" if ipaddress.ip_address(ip).version==4 else "IPv6"
    return {"clusterIP":ip,"ipFamilyPolicy":"SingleStack","ipFamilies":[family]}


def static_cluster_matches(observed,expected):
    if "clusterIP" not in expected:return True
    return (observed.get("clusterIP")==expected["clusterIP"] and
            observed.get("clusterIPs",[expected["clusterIP"]])==[expected["clusterIP"]] and
            observed.get("ipFamilyPolicy",expected["ipFamilyPolicy"])==expected["ipFamilyPolicy"] and
            observed.get("ipFamilies",expected["ipFamilies"])==expected["ipFamilies"])


def validate_spec(spec):
    required={"schema","name","namespace","context","profile","replicas","min_available",
               "engine","image","image_review_sha256","artifact","pool","router","slots"}
    need(type(spec) is dict and required<=set(spec)<=required|{"runtime_contract"},"invalid serving fields")
    need(spec["schema"]==SCHEMA,"unsupported serving schema")
    for k in ("name","namespace","profile"):valid(spec[k],DNS,"invalid "+k)
    need(spec["namespace"] not in ("default","kube-system","kube-public","kube-node-lease"),"dedicated namespace required")
    valid(spec["context"],CONTEXT,"explicit bounded Kubernetes context required")
    contract=spec.get("runtime_contract")
    need(spec["engine"] in ENGINES and (contract==RUNTIME_CONTRACT or "runtime_contract" not in spec and spec["engine"]=="vllm"),
         "non-vLLM engine requires explicit reviewed runtime contract")
    valid(spec["image"],IMAGE,"reviewed immutable image digest required")
    valid(spec["image_review_sha256"],HASH,"image review digest required")
    artifact=spec["artifact"]
    artifact_fields={"id","manifest_sha256","review_sha256","claim","tokenizer_subpath","kv_bytes_per_token","max_context"}
    need(type(artifact) is dict and set(artifact)==(artifact_fields|{"format"} if contract==RUNTIME_CONTRACT else artifact_fields),
         "invalid reviewed artifact fields")
    if contract==RUNTIME_CONTRACT:
        expected="gguf" if spec["engine"]=="llama_cpp" else "safetensors"
        need(artifact["format"]==expected,"engine-specific reviewed model artifact format required")
        if expected=="gguf":need(artifact["tokenizer_subpath"]==".","GGUF must use embedded tokenizer")
    for k in ("id","manifest_sha256","review_sha256"):valid(artifact[k],HASH,"invalid artifact digest")
    need(artifact["id"]==sha({"manifest_sha256":artifact["manifest_sha256"],"review_sha256":artifact["review_sha256"]}),
         "artifact ID must bind reviewed manifest and review")
    valid(artifact["claim"],DNS,"invalid pre-existing model claim")
    sub=artifact["tokenizer_subpath"]
    need(isinstance(sub,str) and 0<len(sub)<=256 and not any(c in sub for c in ("\\","\x00","\n","\r")),"invalid tokenizer path")
    p=PurePosixPath(sub)
    need(not p.is_absolute() and ".." not in p.parts and not sub.startswith("/") and all(re.fullmatch(r"[A-Za-z0-9._-]+",x) for x in p.parts),
         "tokenizer must be in immutable model directory")
    integer(artifact["kv_bytes_per_token"],1,2**30,"invalid KV estimate")
    integer(artifact["max_context"],128,16384,"invalid context")
    pool=spec["pool"]
    keys(pool,("name","review_sha256"),"dedicated engine pool")
    valid(pool["name"],DNS,"invalid dedicated serving pool label")
    valid(pool["review_sha256"],HASH,"dedicated pool review digest required")
    router=spec["router"]
    keys(router,("namespace","pod_label_key","pod_label_value"),"router")
    valid(router["namespace"],DNS,"invalid router namespace")
    need(router["namespace"] not in ("default","kube-system","kube-public","kube-node-lease"),"dedicated router namespace required")
    valid(router["pod_label_key"],KEY,"invalid router label key")
    valid(router["pod_label_value"],DNS,"invalid router label value")
    slots=spec["slots"]
    need(type(slots) is list and 1<=len(slots)<=MAX_REPLICAS,"static reviewed replica roster required (1..128)")
    seen=set();credentials=set();tls=set();ips=set()
    for slot in slots:
        fields={"replica","node","tls_secret","api_token_secret","api_token_key"}
        need(type(slot) is dict and fields<=set(slot)<=fields|{"cluster_ip"},"invalid engine slot fields")
        if "cluster_ip" in slot:
            ip=private_cluster_ip(slot["cluster_ip"]);need(ip not in ips,"duplicate static ClusterIP");ips.add(ip)
        wid=valid(slot["replica"],DNS,"invalid replica ID")
        valid(slot["node"],FQDN,"invalid node hostname")
        secret=valid(slot["api_token_secret"],DNS,"invalid token Secret")
        key=valid(slot["api_token_key"],KEY,"invalid token key")
        tls_secret=valid(slot["tls_secret"],DNS,"invalid replica TLS Secret")
        need(wid not in seen and (secret,key) not in credentials and tls_secret not in tls and secret!=tls_secret,
             "Replica IDs, credential references and TLS Secrets must be distinct")
        seen.add(wid);credentials.add((secret,key));tls.add(tls_secret)
    need(not ({a for a,_ in credentials}&tls),"TLS and API-token Secrets must not overlap")
    replicas=integer(spec["replicas"],0,len(slots),"invalid replica count")
    integer(spec["min_available"],0,replicas,"min_available must not exceed replicas")
    # Canonical order makes scale choices stable and portable.
    out=copy.deepcopy(spec)
    out["slots"].sort(key=lambda x:(x["node"],x["replica"]))
    return out


def immutable_identity(s):
    return (s["context"],s["namespace"],s["name"],s["profile"],s["slots"],s["pool"]["name"],s["router"])


def runtime_sha(s):
    return sha({k:v for k,v in s.items() if k not in ("replicas","min_available")})


def active_slots(spec):
    s=validate_spec(spec)
    by_node={}
    for slot in s["slots"]:by_node.setdefault(slot["node"],[]).append(slot["replica"])
    order=[]
    for i in range(max(map(len,by_node.values()))):
        for n in sorted(by_node):
            if i<len(by_node[n]):order.append(by_node[n][i])
    return set(order[:s["replicas"]])


def deployment_name(spec,slot):
    # Stable per enrolled slot even across immutable model/image changes.
    return "gf-sv-"+spec["name"][:22]+"-"+slot["replica"][:22]+"-"+sha([spec["name"],slot["replica"]])[:8]


def _probe(period,threshold):
    return {"httpGet":{"path":"/health","port":8443,"scheme":"HTTPS"},"periodSeconds":period,
            "timeoutSeconds":4,"failureThreshold":threshold}


def render_service(spec):
    s=validate_spec(spec);active=active_slots(s);r=runtime_sha(s);d=sha(s)
    artifact=s["artifact"];prefix="/models/"+artifact["id"]
    model=prefix+"/model";tokenizer=str(PurePosixPath(model)/artifact["tokenizer_subpath"])
    items=[]
    for slot in s["slots"]:
        wid=slot["replica"];meta={"app":"gf-dedicated-engine",LABEL:s["name"],WORKER:wid}
        resources={"requests":{"cpu":"2","memory":"8Gi","nvidia.com/gpu":"1"},
                   "limits":{"cpu":"8","memory":"32Gi","nvidia.com/gpu":"1"}}
        security={"allowPrivilegeEscalation":False,"capabilities":{"drop":["ALL"]}}
        mnt={"name":"model","mountPath":"/models","readOnly":True}
        c={"name":"engine","image":s["image"],"imagePullPolicy":"IfNotPresent",
           "command":["python3","-m","vllm.entrypoints.openai.api_server"],
           "args":["--model",model,"--tokenizer",tokenizer,"--host","0.0.0.0","--port","8443",
                   "--ssl-keyfile","/engine-tls/tls.key","--ssl-certfile","/engine-tls/tls.crt",
                   "--served-model-name",s["profile"],"--max-model-len",str(artifact["max_context"]),
                   "--tensor-parallel-size","1","--pipeline-parallel-size","1","--disable-log-requests"],
           "env":[{"name":"VLLM_API_KEY","valueFrom":{"secretKeyRef":{"name":slot["api_token_secret"],"key":slot["api_token_key"]}}},
                  {"name":"HF_HUB_OFFLINE","value":"1"},{"name":"TRANSFORMERS_OFFLINE","value":"1"}],
           "resources":resources,"securityContext":security,"ports":[{"name":"https","containerPort":8443}],
           "volumeMounts":[mnt,{"name":"engine-tls","mountPath":"/engine-tls","readOnly":True},
                           {"name":"shm","mountPath":"/dev/shm"}],
           "startupProbe":_probe(5,180),"readinessProbe":_probe(5,3),"livenessProbe":_probe(20,6)}
        init={"name":"verify-model","image":s["image"],"imagePullPolicy":"IfNotPresent",
              "command":["python3","-I","-c",VERIFY_CODE],
              "args":[model,prefix+"/manifest.json",artifact["manifest_sha256"]],
              "resources":{"requests":{"cpu":"250m","memory":"128Mi"},"limits":{"cpu":"2","memory":"512Mi"}},
              "securityContext":security,"volumeMounts":[mnt]}
        if s.get("runtime_contract")==RUNTIME_CONTRACT:
            args=["--engine",s["engine"],"--artifact-root",prefix,
                  "--manifest-sha256",artifact["manifest_sha256"],"--review-sha256",artifact["review_sha256"],
                  "--profile",s["profile"],"--max-context",str(artifact["max_context"]),
                  "--tokenizer-subpath",artifact["tokenizer_subpath"],"--kv-bytes-per-token",str(artifact["kv_bytes_per_token"])]
            c["command"]=["python3","/app/serving_image.py"];c["args"]=["run",*args]
            c["env"]=[{"name":"HF_HUB_OFFLINE","value":"1"},{"name":"TRANSFORMERS_OFFLINE","value":"1"}]
            c["volumeMounts"].append({"name":"engine-token","mountPath":"/engine-token","readOnly":True})
            init["command"]=["python3","/app/serving_image.py"];init["args"]=["verify-artifact",*args]
        pod={"automountServiceAccountToken":False,"securityContext":{"runAsNonRoot":True,"runAsUser":1000,
             "fsGroup":1000,"seccompProfile":{"type":"RuntimeDefault"}},"terminationGracePeriodSeconds":120,
             "initContainers":[init],"containers":[c],"nodeSelector":{"kubernetes.io/hostname":slot["node"],
              "gpu-fabric.io/serving-pool":s["pool"]["name"],
              "nvidia.com/gpu.sharing-strategy":"none","nvidia.com/mig.strategy":"none"},
             "volumes":[{"name":"model","persistentVolumeClaim":{"claimName":artifact["claim"],"readOnly":True}},
                        {"name":"engine-tls","secret":{"secretName":slot["tls_secret"],"defaultMode":288,"items":[{"key":"tls.crt","path":"tls.crt"},{"key":"tls.key","path":"tls.key"}]}},
                        {"name":"shm","emptyDir":{"medium":"Memory","sizeLimit":"2Gi"}}],
             "affinity":{"podAntiAffinity":{"preferredDuringSchedulingIgnoredDuringExecution":[
                 {"weight":100,"podAffinityTerm":{"labelSelector":{"matchLabels":{LABEL:s["name"]}},"topologyKey":"kubernetes.io/hostname"}}]}}}
        if s.get("runtime_contract")==RUNTIME_CONTRACT:
            pod["volumes"].append({"name":"engine-token","secret":{"secretName":slot["api_token_secret"],"defaultMode":288,
                                                  "items":[{"key":slot["api_token_key"],"path":"token"}]}})
        name=deployment_name(s,slot)
        items.append({"apiVersion":"apps/v1","kind":"Deployment",
                      "metadata":{"name":name,"namespace":s["namespace"],"labels":meta,"annotations":{REVISION:r,SPEC_REV:d}},
                      "spec":{"replicas":1 if wid in active else 0,"strategy":{"type":"Recreate"},
                              "selector":{"matchLabels":meta},"progressDeadlineSeconds":1200,"revisionHistoryLimit":2,
                              "template":{"metadata":{"labels":meta,"annotations":{REVISION:r}},"spec":pod}}})
        items.append({"apiVersion":"v1","kind":"Service","metadata":{"name":name,"namespace":s["namespace"],"labels":meta},
                      "spec":{"type":"ClusterIP","selector":meta,"ports":[{"name":"https","port":8443,"targetPort":"https"}],
                              **static_cluster_fields(slot)}})
    # Only the separately reviewed router may access the private engine API.
    # Kubernetes NetworkPolicies are additive; broad overlapping policies and
    # privileged traffic paths must be independently eliminated.
    router=s["router"]
    items.append({"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                  "metadata":{"name":"gf-sv-"+s["name"][:35]+"-"+sha(s["name"])[:8]+"-net","namespace":s["namespace"],"labels":{LABEL:s["name"]}},
                  "spec":{"podSelector":{"matchLabels":{LABEL:s["name"]}},"policyTypes":["Ingress","Egress"],
                          "ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":router["namespace"]}},
                                              "podSelector":{"matchLabels":{router["pod_label_key"]:router["pod_label_value"]}}}],
                                      "ports":[{"protocol":"TCP","port":8443}]}],"egress":[]}})
    return {"apiVersion":"v1","kind":"List","items":items}


def new_state(spec):
    s=validate_spec(spec)
    return {"schema":STATE,"generation":1,"history":[{"generation":1,"spec":s,"sha256":sha(s)}]}


def validate_state(state):
    keys(state,("schema","generation","history"),"service history")
    need(state["schema"]==STATE and type(state["history"]) is list and 1<=len(state["history"])<=MAX_HISTORY,
         "invalid history")
    records=[];base=None
    for i,r in enumerate(state["history"],1):
        keys(r,("generation","spec","sha256"),"generation")
        s=validate_spec(r["spec"])
        need(r["generation"]==i and r["sha256"]==sha(s),"history revision mismatch")
        if base:need(immutable_identity(base)==immutable_identity(s),"history enrollment identity changed")
        else:base=s
        records.append({"generation":i,"spec":s,"sha256":sha(s)})
    need(state["generation"]==len(records),"history current generation mismatch")
    return {"schema":STATE,"generation":len(records),"history":records}


def change_state(state,spec):
    state=validate_state(state);s=validate_spec(spec);prior=state["history"][-1]["spec"]
    need(immutable_identity(prior)==immutable_identity(s),"static replica/name/context/profile/pool/router identity cannot be mutated")
    need(len(state["history"])<MAX_HISTORY,"history full; operator must archive and re-review")
    if sha(s)==sha(prior):return state
    generation=state["generation"]+1
    return {"schema":STATE,"generation":generation,"history":[*state["history"],{"generation":generation,"spec":s,"sha256":sha(s)}]}


def scale_state(state,replicas,min_available=None):
    s=copy.deepcopy(validate_state(state)["history"][-1]["spec"]);s["replicas"]=replicas
    if min_available is not None:s["min_available"]=min_available
    return change_state(state,s)


def rollback_state(state,generation):
    state=validate_state(state);integer(generation,1,state["generation"],"unknown restore generation")
    return change_state(state,state["history"][generation-1]["spec"])


def plan_service(desired,previous=None):
    s=validate_spec(desired);old=validate_spec(previous) if previous is not None else None
    if old:
        need(immutable_identity(old)==immutable_identity(s),"cannot change static serving identity")
    now=active_slots(s);prior=active_slots(old) if old else set()
    old_rev=runtime_sha(old) if old else None;new_rev=runtime_sha(s)
    actions=[]
    for slot in s["slots"]:
        wid=slot["replica"];a=wid in prior;b=wid in now
        action=("start" if b else "create_inactive") if old is None else ("stop" if a and not b else "start" if b and not a else
                  "replace" if a and b and old_rev!=new_rev else "update_inactive" if not a and not b and old_rev!=new_rev else "unchanged")
        actions.append({"replica":wid,"deployment":deployment_name(s,slot),"action":action,
                        "requires_router_drain":a and action in ("stop","replace"),"desired_replicas":int(b),
                        "candidate_private_origin":f"https://{deployment_name(s,slot)}.{s['namespace']}.svc:8443",
                        "cluster_ip":slot.get("cluster_ip"),"router_activation_authorized":False})
    priority={"create_inactive":0,"update_inactive":0,"start":1,"replace":2,"stop":3,"unchanged":4}
    actions.sort(key=lambda x:(priority[x["action"]],x["replica"]))
    result={"schema":"gf-serving-plan-v1","context":s["context"],"namespace":s["namespace"],"spec":s,
            "previous":old,"runtime_sha256":new_rev,"desired_replicas":s["replicas"],"min_available":s["min_available"],
            "actions":actions,"manifest":render_service(s),
            "warnings":["One whole NVIDIA GPU per distinct dedicated replica; no Hub Worker token, MIG/MPS/HAMi.",
                        "Kubernetes health is local engine readiness only. Router endpoint TLS identity, credentials and ownership must be approved separately.",
                        "Recreate per replica; remove one active endpoint from router and drain its requests before replacing or stopping; no unsafe surge.",
                        "Model mount read-only; external administrators must protect underlying PVC and review model/image/license.",
                        "Plan is not a live change or a GPU/cluster attestation."]}
    result["plan_sha256"]=sha(result)
    return result


def _contains(actual,expected):
    """Compare reviewed fields while tolerating Kubernetes defaulted fields."""
    if type(expected) is dict:
        return type(actual) is dict and all(k in actual and _contains(actual[k],v) for k,v in expected.items())
    if type(expected) is list:
        return type(actual) is list and len(actual)==len(expected) and all(_contains(a,b) for a,b in zip(actual,expected))
    return actual==expected


def _safe_template(template):
    pod=template.get("spec",{})
    if any(pod.get(k) for k in ("hostNetwork","hostPID","hostIPC","shareProcessNamespace")) or pod.get("automountServiceAccountToken") is not False:return False
    if any("hostPath" in x for x in pod.get("volumes",[])):return False
    if any(c.get("securityContext",{}).get("privileged") or c.get("securityContext",{}).get("capabilities",{}).get("add")
           or c.get("envFrom") for c in pod.get("containers",[])+pod.get("initContainers",[])):return False
    return True


def service_status(spec,observed_deployments,observed_services=None):
    s=validate_spec(spec);desired=render_service(s)["items"];reports=[]
    if isinstance(observed_deployments,dict):observed_deployments=observed_deployments["items"]
    need(type(observed_deployments) is list,"deployment observation list required")
    by_name={}
    for o in observed_deployments:
        n=o["metadata"]["name"];need(n not in by_name,"duplicate deployment observation");by_name[n]=o
    services={}
    if observed_services is not None:
        if isinstance(observed_services,dict):observed_services=observed_services["items"]
        need(isinstance(observed_services,list),"invalid Service observation")
        for o in observed_services:
            n=o["metadata"]["name"];need(n not in services,"duplicate Service observation");services[n]=o
    for obj in desired:
        if obj["kind"]!="Deployment":continue
        name=obj["metadata"]["name"];wid=obj["metadata"]["labels"][WORKER];replicas=obj["spec"]["replicas"]
        actual=by_name.get(name,{});meta=actual.get("metadata",{});status=actual.get("status",{});template=actual.get("spec",{}).get("template",{}).get("metadata",{})
        same=meta.get("namespace")==s["namespace"] and meta.get("labels",{}).get(LABEL)==s["name"] and meta.get("labels",{}).get(WORKER)==wid
        revision=template.get("annotations",{}).get(REVISION)
        observed_generation=meta.get("generation");reported_generation=status.get("observedGeneration")
        ready=status.get("readyReplicas",0);available=status.get("availableReplicas",0)
        matched=bool(same and revision==runtime_sha(s) and actual.get("spec",{}).get("replicas")==replicas
                     and type(observed_generation) is int and type(reported_generation) is int and reported_generation>=observed_generation
                     and status.get("replicas",0)==ready==available==replicas
                     and _safe_template(actual.get("spec",{}).get("template",{}))
                     and _contains(actual.get("spec",{}).get("template",{}),obj["spec"]["template"])
                     and actual.get("spec",{}).get("selector")==obj["spec"]["selector"])
        service=services.get(name,{})
        service_spec=service.get("spec",{})
        slot=next(x for x in s["slots"] if x["replica"]==wid)
        service_matches=bool(service.get("metadata",{}).get("namespace")==s["namespace"] and
                             service.get("metadata",{}).get("labels",{}).get(LABEL)==s["name"] and
                             service_spec.get("type")=="ClusterIP" and not service_spec.get("externalIPs") and
                             service_spec.get("selector")==obj["metadata"]["labels"] and
                             len(service_spec.get("ports",[]))==1 and
                             any(p.get("port")==8443 and p.get("targetPort")=="https" for p in service_spec.get("ports",[])) and
                             static_cluster_matches(service_spec,static_cluster_fields(slot)))
        reports.append({"replica":wid,"deployment":name,"desired_replicas":replicas,"observed_revision_sha256":revision,
                        "kubernetes_matches":matched,"kubernetes_ready":ready if same else None,
                        "private_service_matches":service_matches if observed_services is not None else None,
                        "cluster_ip":slot.get("cluster_ip"),
                        "candidate_private_origin":f"https://{name}.{s['namespace']}.svc:8443",
                        "router_activation_authorized":False})
    selected=[x for x in reports if x["desired_replicas"]]
    return {"schema":"gf-serving-status-v1","desired_replicas":s["replicas"],
            "kubernetes_ready_replicas":sum(x["kubernetes_matches"] for x in selected),
            "private_services_observed":sum(x["private_service_matches"] is True for x in selected),
            "desired_state_observed":all(x["kubernetes_matches"] and x["private_service_matches"] is not False for x in reports),
            "acceptance_confirmed":False,"replicas":reports,
            "notes":"Observation only; Kubernetes engine readiness is not proof of endpoint TLS identity, router activation, model correctness or real GPU execution."}


def read_json(path):
    with open(path,"rb") as f:data=f.read(16*1024*1024+1)
    need(len(data)<=16*1024*1024,"input too large")
    def pairs(values):
        out={}
        for k,v in values:
            need(k not in out,"duplicate JSON field")
            out[k]=v
        return out
    def invalid(_):
        raise ValueError("non-finite JSON")
    return json.loads(data,object_pairs_hook=pairs,parse_constant=invalid)


def apply_service(plan,*,context,namespace,confirm_plan_sha256,confirm_pool_review_sha256,
                  execute=False,wave_replica=None,confirm_router_drained_plan_sha256=None,runner=None):
    """Explicit read/write operator operation. Default is server-side dry run.

    Live use needs actual pool ownership/router drain verification outside this
    module; attestation is not a Hub API receipt or authorization.
    """
    rebuilt=plan_service(plan["spec"],plan.get("previous"))
    need(plan==rebuilt and confirm_plan_sha256==plan["plan_sha256"],"plan changed or acknowledgement mismatch")
    s=rebuilt["spec"]
    need(context==s["context"] and namespace==s["namespace"],"trusted context/namespace mismatch")
    need(confirm_pool_review_sha256==s["pool"]["review_sha256"],"reviewed dedicated pool acknowledgement required")
    if execute:need(wave_replica is not None,"live apply requires exactly one explicit replica wave")
    if wave_replica is not None:
        a=next((x for x in rebuilt["actions"] if x["replica"]==wave_replica),None)
        need(a is not None,"unknown replica wave")
        if execute and a["requires_router_drain"]:
            need(confirm_router_drained_plan_sha256==plan["plan_sha256"],"operator-confirmed router endpoint drain required")
        chosen=[x for x in rebuilt["manifest"]["items"] if x["kind"]=="NetworkPolicy" or x["metadata"]["name"]==a["deployment"]]
    else:chosen=rebuilt["manifest"]["items"]
    def invoke(*args,payload=None):
        cmd=["kubectl","--context",context,"--namespace",namespace,"--request-timeout=20s",*args]
        if runner:return runner(cmd,payload)
        try:
            r=subprocess.run(cmd,input=json.dumps(payload) if payload else None,text=True,capture_output=True,timeout=30,check=True)
            need(len(r.stdout)<=16*1024*1024,"Kubernetes result too large")
            return {"ok":True} if args and args[0]=="apply" else (json.loads(r.stdout) if r.stdout.strip() else {})
        except (OSError,subprocess.SubprocessError,ValueError):raise ValueError("Kubernetes operation failed") from None
    for n in sorted({slot["node"] for slot in s["slots"] if wave_replica is None or slot["replica"]==wave_replica}):
        obs=invoke("get","node",n,"-o","json")
        labels=obs.get("metadata",{}).get("labels",{})
        need(labels.get("kubernetes.io/hostname")==n and labels.get("gpu-fabric.io/serving-pool")==s["pool"]["name"]
             and labels.get("nvidia.com/gpu.sharing-strategy")=="none" and labels.get("nvidia.com/mig.strategy")=="none"
             and labels.get("nvidia.com/gpu.replicas","1")=="1"
             and "shared" not in labels.get("nvidia.com/gpu.product","").lower()
             and not obs.get("spec",{}).get("unschedulable")
             and any(c.get("type")=="Ready" and c.get("status")=="True" for c in obs.get("status",{}).get("conditions",[]))
             and str(obs.get("status",{}).get("allocatable",{}).get("nvidia.com/gpu","0")).isdigit()
             and int(obs.get("status",{}).get("allocatable",{}).get("nvidia.com/gpu","0"))>0,
             "node lacks reviewed exclusive serving-pool GPU labels")
        target_count=sum(slot["node"]==n and slot["replica"] in active_slots(s) for slot in s["slots"])
        need(int(obs["status"]["allocatable"]["nvidia.com/gpu"])>=target_count,"advertised whole-GPU capacity below desired service placement")
        pods=invoke("get","pods","--all-namespaces","--field-selector","spec.nodeName="+n,"-o","json")
        need(not any(p.get("metadata",{}).get("labels",{}).get("app")=="gf-worker" and p.get("status",{}).get("phase") not in ("Succeeded","Failed")
                     for p in pods.get("items",[])),"application Hub Worker overlaps dedicated serving node")
        for p in pods.get("items",[]):
            if p.get("status",{}).get("phase") in ("Succeeded","Failed"):continue
            own=p.get("metadata",{}).get("namespace")==namespace and p.get("metadata",{}).get("labels",{}).get(LABEL)==s["name"]
            containers=p.get("spec",{}).get("containers",[])+p.get("spec",{}).get("initContainers",[])
            need(own or not any("nvidia.com/gpu" in c.get("resources",{}).get(k,{}) for c in containers for k in ("requests","limits")),
                 "other NVIDIA GPU workload overlaps dedicated service pool")
    old=rebuilt["previous"];old_items={(x["kind"],x["metadata"]["name"]):x for x in render_service(old)["items"]} if old else {}
    actual_destructive=False
    # Read live objects before each dry run; reject unrelated or unexpected
    # resources even when the same name was supplied by an operator.
    # The manifest uses only pre-reviewed fixed resource kinds.
    for obj in chosen:
        kind=obj["kind"].lower();name=obj["metadata"]["name"]
        existing=invoke("get",kind,name,"--ignore-not-found","-o","json")
        if existing:
            m=existing.get("metadata",{});labels=m.get("labels",{})
            need(m.get("namespace")==namespace and labels.get(LABEL)==s["name"],"resource ownership mismatch")
            prior=old_items.get((obj["kind"],name))
            if obj["kind"]=="Deployment":
                need(labels.get(WORKER)==obj["metadata"]["labels"][WORKER] and existing.get("spec",{}).get("selector")==obj["spec"]["selector"],
                     "replica selector/ownership conflict")
                actual=existing.get("spec",{}).get("template",{}).get("metadata",{}).get("annotations",{}).get(REVISION)
                allowed={obj["spec"]["template"]["metadata"]["annotations"][REVISION]}
                if prior:allowed.add(prior["spec"]["template"]["metadata"]["annotations"][REVISION])
                need(actual in allowed,"unreviewed live engine revision")
                expected_templates=[obj["spec"]["template"]]+([prior["spec"]["template"]] if prior else [])
                need(_safe_template(existing.get("spec",{}).get("template",{})) and any(_contains(existing.get("spec",{}).get("template",{}),t) for t in expected_templates),
                     "unreviewed live engine template")
                observed_count=existing.get("spec",{}).get("replicas")
                expected_counts={obj["spec"]["replicas"]}
                if prior:expected_counts.add(prior["spec"]["replicas"])
                need(type(observed_count) is int and observed_count in expected_counts,"unreviewed live replica count")
                actual_destructive=actual_destructive or bool(observed_count and
                    (observed_count>obj["spec"]["replicas"] or actual!=obj["spec"]["template"]["metadata"]["annotations"][REVISION]))
            elif obj["kind"]=="Service":
                spec0=existing.get("spec",{})
                need(labels.get(WORKER)==obj["metadata"]["labels"][WORKER] and spec0.get("type")=="ClusterIP"
                     and not spec0.get("externalIPs") and spec0.get("selector")==obj["spec"]["selector"]
                     and len(spec0.get("ports",[]))==1 and spec0["ports"][0].get("port")==8443
                     and spec0["ports"][0].get("targetPort")=="https"
                     and static_cluster_matches(spec0,obj["spec"]),"unreviewed live Service exposure or static ClusterIP changed")
            elif obj["kind"]=="NetworkPolicy":
                # The policy spec for this immutable router identity must not
                # be replaced if it contains unreviewed network permission.
                need(existing.get("spec",{}).get("podSelector")==obj["spec"]["podSelector"]
                     and set(existing["spec"].get("policyTypes",[]))=={"Ingress","Egress"}
                     and existing["spec"].get("ingress",[])==obj["spec"]["ingress"]
                     and existing["spec"].get("egress",[])==[],"unreviewed live network policy")
    if execute and (a["requires_router_drain"] or actual_destructive):
        need(confirm_router_drained_plan_sha256==plan["plan_sha256"],"observed active replica requires confirmed drain")
        # Guard minimum engine-ready capacity. Router drain and endpoint acceptance are separate and
        # must additionally be confirmed by the maintenance operator.
        existing=invoke("get","deployments","-l",LABEL+"="+s["name"],"-o","json")
        observations=existing.get("items",[])
        ready_names=set()
        for revision_spec in ([old,s] if old else [s]):
            for observation in service_status(revision_spec,observations)["replicas"]:
                if observation["desired_replicas"]==1 and observation["kubernetes_matches"] and observation["deployment"]!=a["deployment"]:
                    ready_names.add(observation["deployment"])
        ready=len(ready_names)
        need(ready>=s["min_available"],"minimum available engine capacity would be violated")
    # No forced conflicts, prune, deletion or shell execution.
    # Install isolation before creating an exposed engine. Apply stays non-atomic;
    # operator must inspect partial failures and reconcile before another wave.
    chosen=sorted(chosen,key=lambda x:{"NetworkPolicy":0,"Service":1,"Deployment":2}[x["kind"]])
    payload={"apiVersion":"v1","kind":"List","items":chosen}
    invoke("apply","--server-side","--dry-run=server","--field-manager=gpu-fabric-serving","-f","-","-o","name",payload=payload)
    if execute:invoke("apply","--server-side","--field-manager=gpu-fabric-serving","-f","-","-o","name",payload=payload)
    return {"mode":"live_single_replica_wave" if execute else "server_dry_run",
            "plan_sha256":plan["plan_sha256"],"replica":wave_replica,"resources":len(chosen),
            "cluster_changed":bool(execute),"acceptance_confirmed":False,
            "next_step":"Verify router endpoint remains drained, engine TLS and workload health before any further wave."}


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest="command",required=True)
    a=sub.add_parser("plan");a.add_argument("spec");a.add_argument("--previous")
    a=sub.add_parser("render");a.add_argument("spec")
    a=sub.add_parser("init");a.add_argument("spec")
    a=sub.add_parser("update");a.add_argument("state");a.add_argument("spec")
    a=sub.add_parser("scale");a.add_argument("state");a.add_argument("replicas",type=int);a.add_argument("--min-available",type=int)
    a=sub.add_parser("rollback");a.add_argument("state");a.add_argument("generation",type=int)
    a=sub.add_parser("status");a.add_argument("spec");a.add_argument("deployments");a.add_argument("--services")
    a=sub.add_parser("apply");a.add_argument("plan");a.add_argument("--context",required=True);a.add_argument("--namespace",required=True)
    a.add_argument("--confirm-plan-sha256",required=True);a.add_argument("--confirm-pool-review-sha256",required=True)
    a.add_argument("--execute",action="store_true");a.add_argument("--wave-replica");a.add_argument("--confirm-router-drained-plan-sha256")
    v=p.parse_args(argv)
    try:
        if v.command=="plan":r=plan_service(read_json(v.spec),read_json(v.previous) if v.previous else None)
        elif v.command=="render":r=render_service(read_json(v.spec))
        elif v.command=="init":r=new_state(read_json(v.spec))
        elif v.command=="update":r=change_state(read_json(v.state),read_json(v.spec))
        elif v.command=="scale":r=scale_state(read_json(v.state),v.replicas,v.min_available)
        elif v.command=="rollback":r=rollback_state(read_json(v.state),v.generation)
        elif v.command=="status":r=service_status(read_json(v.spec),read_json(v.deployments),read_json(v.services) if v.services else None)
        else:r=apply_service(read_json(v.plan),context=v.context,namespace=v.namespace,confirm_plan_sha256=v.confirm_plan_sha256,
                             confirm_pool_review_sha256=v.confirm_pool_review_sha256,execute=v.execute,wave_replica=v.wave_replica,
                             confirm_router_drained_plan_sha256=v.confirm_router_drained_plan_sha256)
        print(json.dumps(r,indent=2));return 0
    except (ValueError,TypeError,KeyError,AttributeError,OSError):p.error("invalid service plan, state, input or operator prerequisites")


if __name__=="__main__":raise SystemExit(main())

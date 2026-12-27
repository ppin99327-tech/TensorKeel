"""Operator-controlled native whole-GPU NCCL group admission and acceptance.

No remote shell, arbitrary commands, GPU sharing, or automatic cluster changes.
"""
import argparse, contextlib, hashlib, ipaddress, json, math, os, re, signal, sqlite3, subprocess, sys, tempfile, time
from pathlib import Path

from rdma_fabric import plan_group, validate_inventory, gpu_uuid, MAX_GPUS, MAX_AGE_SECONDS
from rdma_link_test import private_address

SCHEMA="gf-native-nccl-v1"
LABEL="gpu-fabric.io/distributed-group"
IMAGE=re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,254}@sha256:[0-9a-f]{64}")
DNS=re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
IFACE=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,14}")
HEX=re.compile(r"[0-9a-f]{64}")
TASK="native-nccl-allreduce"

def need(ok,msg):
    if not ok:raise ValueError(msg)
def canonical(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
def sha(v):return hashlib.sha256(canonical(v)).hexdigest()
def bounded(value,lo,hi):need(type(value) is int and lo<=value<=hi,"integer outside bounds");return value
def identifier(v):need(type(v) is str and DNS.fullmatch(v),"invalid DNS label");return v
def read(path):
    p=Path(path);need(p.is_file() and not p.is_symlink() and p.stat().st_size<=8*1024*1024,"regular bounded JSON required")
    def pairs(items):
        r={}
        for k,v in items:need(k not in r,"duplicate field");r[k]=v
        return r
    return json.loads(p.read_bytes(),object_pairs_hook=pairs,parse_constant=lambda _:(_ for _ in ()).throw(ValueError("nonfinite")))
def write_new(path,data):
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,"wb") as f:f.write(canonical(data)+b"\n");f.flush();os.fsync(f.fileno())

def plan(s,now=None):
    now=time.time() if now is None else now
    need(type(s) is dict and set(s)=={"inventories","approvals","slots","request","kubernetes_nodes","deployment"},"scenario fields required")
    d=s["deployment"];need(type(d) is dict and set(d)=={"name","namespace","image","rendezvous_ip","rendezvous_port","node_interfaces","elements","iterations","timeout_seconds","mode"},"deployment fields required")
    group=identifier(d["name"]);need(len(group)<=34,"group name too long");ns=identifier(d["namespace"])
    need(type(d["image"]) is str and IMAGE.fullmatch(d["image"]),"immutable reviewed rank-runner image required")
    ip=private_address(d["rendezvous_ip"]);port=bounded(d["rendezvous_port"],1024,65535)
    elements=bounded(d["elements"],1,16*1024*1024);iterations=bounded(d["iterations"],1,100);timeout=bounded(d["timeout_seconds"],30,900)
    need(d["mode"] in ("kubernetes","host"),"invalid deployment mode")
    r=s["request"];kind=r["transport"];count=bounded(r["gpus"],1,MAX_GPUS)
    need(kind in ("tcp","infiniband","rocev2"),"invalid transport")
    need(kind=="tcp" and r.get("min_nodes",1)==r.get("max_nodes",1)==1 or kind!="tcp" and r.get("min_nodes",1)>=2,"single node only for TCP; multi-node must use explicit RDMA")
    if kind!="tcp" and d["mode"]=="kubernetes":need(r.get("rdma_resource"),"Kubernetes RDMA device extended resource required")
    p=plan_group(s["inventories"],s["approvals"],s["slots"],r,now=now,kubernetes_nodes=s["kubernetes_nodes"])
    need(p["feasible_local_topology"] and len(p["placements"])==count,"group unavailable")
    inv=validate_inventory(s["inventories"],now)
    nodes=sorted(p["selected_node_gpu_counts"]);need(len(nodes)>=2 if kind!="tcp" else len(nodes)==1,"wrong node topology")
    need(type(d["node_interfaces"]) is dict and set(d["node_interfaces"])==set(nodes),"exact interfaces required")
    by_node=[];rank=0
    for node in nodes:
        need(type(node) is str and len(node)<=253 and all(DNS.fullmatch(x) for x in node.split(".")),"invalid node name")
        xs=sorted((x for x in p["placements"] if x["node"]==node),key=lambda x:x["gpu_uuid"]);roster=[]
        cfg=d["node_interfaces"][node];need(type(cfg) is dict and set(cfg)=={"socket_interface","gid_index"} and type(cfg["socket_interface"]) is str and IFACE.fullmatch(cfg["socket_interface"]),"invalid network interface")
        gid=cfg["gid_index"];hca=None;rdma_port=None
        if kind!="tcp":
            ports={x["nic_port"] for x in xs};need(len(ports)==1 and None not in ports,"one explicit HCA port per node required")
            selected=inv[node]["ports"][next(iter(ports))];hca=selected["hca"];rdma_port=selected["port"];need(IFACE.fullmatch(hca),"invalid HCA")
            if kind=="rocev2":need(cfg["socket_interface"] in selected["rocev2_up_netdevs"] and type(gid) is int and 0<=gid<=255,"reviewed RoCE interface and GID index required")
            else:need(gid is None,"GID only for RoCE")
        else:need(gid is None,"single-node group does not use GID")
        for x in xs:roster.append({"rank":rank,"gpu_uuid":x["gpu_uuid"]});rank+=1
        by_node.append({"node":node,"ranks":roster,"socket_interface":cfg["socket_interface"],"hca":hca,"rdma_port":rdma_port,"gid_index":gid})
    fixture=p["scope"]=="synthetic_fixture_plan"
    if d["mode"]=="kubernetes":
        # For all nodes (TCP and RDMA), no bypass of scheduler: exact hostname
        # match, Ready state and advertised whole-GPU capacity required.
        kn={x["metadata"]["name"]:x for x in s["kubernetes_nodes"]["items"]}
        for n in by_node:
            row=kn.get(n["node"],{});st=row.get("status",{});alloc=st.get("allocatable",{})
            need(any(c.get("type")=="Ready" and c.get("status")=="True" for c in st.get("conditions",[])) and not row.get("spec",{}).get("unschedulable") and int(alloc.get("nvidia.com/gpu","0"))>=len(n["ranks"]),"Kubernetes node unavailable")
            n["hostname"]=row["metadata"]["labels"]["kubernetes.io/hostname"];need(type(n["hostname"]) is str and len(n["hostname"])<=253,"invalid hostname label")
    out={"schema":SCHEMA,"task":TASK,"source":"synthetic_fixture" if fixture else "operator_inventory","inventory_sha256":sha({"inventories":s["inventories"],"approvals":s["approvals"],"slots":s["slots"]}),"created_at":now,"expires_at":min(x["observed_at"]+MAX_AGE_SECONDS for x in s["inventories"]),"name":group,"namespace":ns,"image":d["image"],"mode":d["mode"],"rendezvous_ip":ip,"rendezvous_port":port,"transport":kind,"fabric_id":p["fabric_id"],"rdma_resource":r.get("rdma_resource"),"world_size":count,"nodes":by_node,"elements":elements,"iterations":iterations,"timeout_seconds":timeout}
    return {"plan":out,"plan_sha256":sha(out),"scope":"PLAN_ONLY","gpu_execution_verified":False}

def checked(envelope):
    need(type(envelope) is dict and type(envelope.get("plan")) is dict and sha(envelope["plan"])==envelope.get("plan_sha256"),"plan digest mismatch")
    p=envelope["plan"];need(p.get("schema")==SCHEMA and p.get("task")==TASK,"invalid plan")
    # Re-validate safety-critical fields even on a copied/rehashed plan.
    need(p["source"] in ("operator_inventory","synthetic_fixture") and p["mode"] in ("kubernetes","host") and p["transport"] in ("tcp","infiniband","rocev2"),"invalid plan scope")
    identifier(p["name"]);identifier(p["namespace"]);need(len(p["name"])<=34 and IMAGE.fullmatch(p["image"]),"invalid plan name/image")
    private_address(p["rendezvous_ip"]);bounded(p["rendezvous_port"],1024,65535)
    bounded(p["world_size"],1,MAX_GPUS);bounded(p["elements"],1,16*1024*1024);bounded(p["iterations"],1,100);bounded(p["timeout_seconds"],30,900)
    need(type(p["nodes"]) is list and 1<=len(p["nodes"])<=p["world_size"],"invalid nodes")
    ids=[];ranks=[];nodes=set()
    for n in p["nodes"]:
        node=n["node"];need(node not in nodes and type(node) is str and all(DNS.fullmatch(x) for x in node.split(".")) and IFACE.fullmatch(n["socket_interface"]),"invalid node")
        nodes.add(node)
        if p["transport"]=="tcp":need(len(p["nodes"])==1 and n["hca"] is None and n["rdma_port"] is None and n["gid_index"] is None,"single node only for TCP")
        else:
            need(len(p["nodes"])>=2 and IFACE.fullmatch(n["hca"]),"invalid RDMA group");bounded(n["rdma_port"],1,255)
            if p["transport"]=="rocev2":bounded(n["gid_index"],0,255)
            else:need(n["gid_index"] is None,"invalid GID")
        need(type(n["ranks"]) is list and n["ranks"],"empty node")
        for x in n["ranks"]:ids.append(gpu_uuid(x["gpu_uuid"]));ranks.append(x["rank"])
    need(len(ids)==len(set(ids))==p["world_size"] and ranks==list(range(p["world_size"])),"invalid rank roster")
    return p

def connection(db):
    c=sqlite3.connect(db,timeout=10,isolation_level=None)
    c.execute("PRAGMA busy_timeout=10000")
    c.execute("CREATE TABLE IF NOT EXISTS groups(id TEXT PRIMARY KEY, plan_sha TEXT NOT NULL, state TEXT NOT NULL, created REAL NOT NULL)")
    c.execute("CREATE TABLE IF NOT EXISTS reservations(gpu TEXT PRIMARY KEY, group_id TEXT NOT NULL)")
    return c

def reserve(db,envelope,scenario,now=None):
    now=time.time() if now is None else now;p=checked(envelope)
    need(p["source"]=="operator_inventory" and p["created_at"]<=now<=p["expires_at"],"fresh nonfixture plan required")
    # Recompute from supplied fresh exact snapshot; prevents fabricated plan
    # with merely recalculated digest from acquiring hardware.
    need(plan(scenario,now=p["created_at"])["plan"]==p,"plan not reproduced by reviewed scenario")
    c=connection(db)
    try:
        c.execute("BEGIN IMMEDIATE")
        need(c.execute("SELECT 1 FROM groups WHERE id=?",(p["name"],)).fetchone() is None,"group identity already used")
        c.execute("INSERT INTO groups VALUES(?,?,?,?)",(p["name"],envelope["plan_sha256"],"reserved",now))
        for n in p["nodes"]:
            for r in n["ranks"]:c.execute("INSERT INTO reservations VALUES(?,?)",(r["gpu_uuid"],p["name"]))
        c.execute("COMMIT")
        return {"group":p["name"],"plan_sha256":envelope["plan_sha256"],"state":"reserved","gpus":p["world_size"],"scope":"LOCAL_CONTROL_PLANE_RESERVATION_ONLY"}
    except sqlite3.IntegrityError:
        c.execute("ROLLBACK");raise ValueError("whole GPU already reserved") from None
    except BaseException:
        if c.in_transaction:c.execute("ROLLBACK")
        raise
    finally:c.close()

def reserved(db,envelope):
    p=checked(envelope);c=connection(db)
    try:
        r=c.execute("SELECT plan_sha,state FROM groups WHERE id=?",(p["name"],)).fetchone()
        need(r==(envelope["plan_sha256"],"reserved"),"active matching group reservation required")
        need({x[0] for x in c.execute("SELECT gpu FROM reservations WHERE group_id=?",(p["name"],))}=={r["gpu_uuid"] for n in p["nodes"] for r in n["ranks"]},"reservation roster mismatch")
    finally:c.close()
    return p

def release(db,envelope,confirm):
    p=reserved(db,envelope);need(confirm=="all-rank-processes-and-pods-stopped","explicit operator stop confirmation required")
    c=connection(db)
    try:
        c.execute("BEGIN IMMEDIATE")
        need(c.execute("UPDATE groups SET state='released' WHERE id=? AND plan_sha=? AND state='reserved'",(p["name"],envelope["plan_sha256"])).rowcount==1,"reservation changed")
        c.execute("DELETE FROM reservations WHERE group_id=?",(p["name"],));c.execute("COMMIT")
    finally:c.close()
    return {"group":p["name"],"state":"released","stop_claim":"operator_confirmation_only"}

def render(db,envelope):
    p=reserved(db,envelope);need(p["mode"]=="kubernetes" and time.time()<=p["expires_at"],"fresh Kubernetes plan required")
    name=p["name"];ns=p["namespace"];labels={LABEL:name};base={"namespace":ns,"labels":labels};items=[]
    def metadata(n):return {"name":n,**base}
    items.append({"apiVersion":"v1","kind":"ConfigMap","metadata":metadata(name+"-plan"),"immutable":True,"data":{"plan.json":canonical(envelope).decode()}})
    items.append({"apiVersion":"v1","kind":"Service","metadata":metadata(name+"-rendezvous"),"spec":{"clusterIP":p["rendezvous_ip"],"selector":{**labels,"gpu-fabric.io/rank-node":"0"},"publishNotReadyAddresses":True,"ports":[{"port":p["rendezvous_port"],"targetPort":p["rendezvous_port"]}]}})
    # Isolated only at Kubernetes network layer. RDMA device datapath requires
    # independently configured fabric segmentation; NetworkPolicy isn't proof.
    peer={"podSelector":{"matchLabels":labels}}
    items.append({"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":metadata(name+"-isolated"),"spec":{"podSelector":{"matchLabels":labels},"policyTypes":["Ingress","Egress"],"ingress":[{"from":[peer]}],"egress":[{"to":[peer]}]}})
    for i,n in enumerate(p["nodes"]):
        req={"nvidia.com/gpu":str(len(n["ranks"]))}
        if p["rdma_resource"]:req[p["rdma_resource"]]="1"
        podlabels={**labels,"gpu-fabric.io/rank-node":str(i)}
        command=["python3","/app/distributed_runtime.py","run-node","--plan","/group/plan.json","--node",n["node"],"--output","/tmp/results.json","--acknowledge","approved-isolated-gpu-group"]
        rank_count=len(n["ranks"])
        c={"name":"rank-runner","image":p["image"],"imagePullPolicy":"IfNotPresent","command":command,"resources":{"requests":{**req,"cpu":str(rank_count),"memory":f"{rank_count}Gi"},"limits":{**req,"cpu":str(2*rank_count),"memory":f"{2*rank_count}Gi"}},"securityContext":{"allowPrivilegeEscalation":False,"readOnlyRootFilesystem":True,"capabilities":{"drop":["ALL"]}},"volumeMounts":[{"name":"plan","mountPath":"/group","readOnly":True},{"name":"scratch","mountPath":"/tmp"},{"name":"shm","mountPath":"/dev/shm"}]}
        pod={"restartPolicy":"Never","automountServiceAccountToken":False,"securityContext":{"runAsNonRoot":True,"runAsUser":1000,"runAsGroup":1000,"fsGroup":1000,"seccompProfile":{"type":"RuntimeDefault"}},"nodeSelector":{"kubernetes.io/hostname":n["hostname"]},"containers":[c],"volumes":[{"name":"plan","configMap":{"name":name+"-plan"}},{"name":"scratch","emptyDir":{"sizeLimit":"512Mi"}},{"name":"shm","emptyDir":{"medium":"Memory","sizeLimit":f"{max(512,128*rank_count)}Mi"}}]}
        items.append({"apiVersion":"batch/v1","kind":"Job","metadata":metadata(f"{name}-node-{i}"),"spec":{"backoffLimit":0,"activeDeadlineSeconds":p["timeout_seconds"]+60,"template":{"metadata":{"labels":podlabels},"spec":pod}}})
    return {"apiVersion":"v1","kind":"List","items":items}


def gpu_roster(run=subprocess.run):
    cmd=["nvidia-smi","--query-gpu=uuid,mig.mode.current","--format=csv,noheader,nounits"]
    rows=run(cmd,capture_output=True,text=True,check=True,timeout=10).stdout.strip().splitlines();need(1<=len(rows)<=MAX_GPUS,"GPU roster absent")
    ids=[]
    for row in rows:
        v=[x.strip() for x in row.split(",")];need(len(v)==2 and v[1].lower() in ("disabled","n/a","[n/a]","not supported","[not supported]"),"MIG state not disabled")
        ids.append(gpu_uuid(v[0]))
    need(len(ids)==len(set(ids)),"duplicate visible GPU")
    return set(ids)

def validate_local(p,n,sysfs="/sys",run=subprocess.run):
    need(gpu_roster(run)=={x["gpu_uuid"] for x in n["ranks"]},"visible physical GPU set differs from reserved roster")
    root=Path(sysfs);iface=root/"class/net"/n["socket_interface"]
    need(iface.is_dir() and (iface/"operstate").read_text().strip() in ("up","unknown"),"reviewed bootstrap interface unavailable")
    if p["transport"]!="tcp":
        q=root/"class/infiniband"/n["hca"]/"ports"/str(n["rdma_port"])
        need((q/"state").read_text().strip()=="4: ACTIVE" and (q/"phys_state").read_text().strip()=="5: LinkUp","reviewed HCA port not active")
        if p["transport"]=="rocev2":
            idx=str(n["gid_index"])
            need((q/"gid_attrs/types"/idx).read_text().strip()=="RoCE v2" and (q/"gid_attrs/ndevs"/idx).read_text().strip()==n["socket_interface"] and int(ipaddress.IPv6Address((q/"gids"/idx).read_text().strip()))!=0,"reviewed RoCE GID unavailable")
        else:need((q/"link_layer").read_text().strip()=="InfiniBand","reviewed InfiniBand port changed")

def rank_environment(p,n,r,log):
    allowed=("PATH","LD_LIBRARY_PATH","CUDA_HOME","NVIDIA_VISIBLE_DEVICES","NVIDIA_DRIVER_CAPABILITIES","LANG","LC_ALL")
    env={k:os.environ[k] for k in allowed if k in os.environ}
    env.update(HOME="/tmp",PYTHONDONTWRITEBYTECODE="1",PYTHONUNBUFFERED="1",CUDA_VISIBLE_DEVICES=r["gpu_uuid"],MASTER_ADDR=p["rendezvous_ip"],MASTER_PORT=str(p["rendezvous_port"]),RANK=str(r["rank"]),WORLD_SIZE=str(p["world_size"]),LOCAL_RANK="0",NCCL_SOCKET_IFNAME="="+n["socket_interface"],NCCL_DEBUG="INFO",NCCL_DEBUG_SUBSYS="INIT,NET,GRAPH",NCCL_DEBUG_FILE=str(log),TORCH_NCCL_ASYNC_ERROR_HANDLING="1",TORCH_NCCL_BLOCKING_WAIT="1",NCCL_IB_DISABLE="1" if p["transport"]=="tcp" else "0")
    if p["transport"]!="tcp":
        env.update(NCCL_NET="IB",NCCL_IB_HCA=f"={n['hca']}:{n['rdma_port']}")
        if n["gid_index"] is not None:env["NCCL_IB_GID_INDEX"]=str(n["gid_index"])
    return env

def enforce_runtime_review():
    # Only evaluation images contain this root-owned immutable marker beside
    # the native runtime. Check before reading a plan, probing a GPU, importing
    # Torch, or creating rank processes. A normal separately reviewed rebuild
    # does not contain it. No environment or CLI flag can disable this gate.
    marker=Path(__file__).resolve().with_name("distributed-evaluation-only")
    need(not os.path.lexists(marker),"evaluation-only distributed image cannot execute GPU ranks; separately reviewed rebuild required")

def rank_execute(envelope,node,rank,log,torch_module=None):
    enforce_runtime_review()
    p=checked(envelope);n=next(x for x in p["nodes"] if x["node"]==node);r=next(x for x in n["ranks"] if x["rank"]==rank)
    need(p["source"]=="operator_inventory" and os.environ.get("CUDA_VISIBLE_DEVICES")==r["gpu_uuid"] and os.environ.get("RANK")==str(rank) and os.environ.get("WORLD_SIZE")==str(p["world_size"]) and os.environ.get("MASTER_ADDR")==p["rendezvous_ip"] and os.environ.get("MASTER_PORT")==str(p["rendezvous_port"]),"rank environment differs from approved roster")
    if torch_module is None:import torch as torch_module
    torch=torch_module
    import datetime
    need(torch.cuda.is_available() and torch.cuda.device_count()==1 and torch.distributed.is_nccl_available(),"real single assigned GPU and NCCL required")
    torch.cuda.set_device(0)
    expected=p["world_size"]*(p["world_size"]+1)/2
    before=time.monotonic();total=0
    try:
        torch.distributed.init_process_group(backend="nccl",init_method="env://",rank=rank,world_size=p["world_size"],timeout=datetime.timedelta(seconds=p["timeout_seconds"]))
        for _ in range(p["iterations"]):
            t=torch.full((p["elements"],),rank+1,dtype=torch.float32,device="cuda:0")
            torch.distributed.all_reduce(t,op=torch.distributed.ReduceOp.SUM)
            torch.cuda.synchronize();need(bool(torch.all(t==expected).item()),"NCCL collective result mismatch");total+=p["elements"]*4
        torch.distributed.barrier()
    finally:
        if torch.distributed.is_initialized():torch.distributed.destroy_process_group()
    elapsed=time.monotonic()-before
    lp=Path(log);need(lp.is_file() and lp.stat().st_size<=4*1024*1024,"bounded NCCL debug log required")
    raw=lp.read_bytes();lines=raw.decode("utf-8","replace")
    # Logs provide corroboration only; they cannot prove GPUDirect or physical
    # link throughput. No silent TCP fallback is allowed for RDMA groups.
    ib=bool(re.search(r"via NET/IB(?:/|\s|$)",lines));sock=bool(re.search(r"via NET/Socket(?:/|\s|$)",lines))
    need(p["transport"]=="tcp" or not sock,"NCCL Socket data-path fallback observed")
    return {"schema":SCHEMA,"plan_sha256":envelope["plan_sha256"],"rank":rank,"node":node,"gpu_uuid":r["gpu_uuid"],"backend":"nccl","scope":"LOCAL_REAL_EXECUTION_OPERATOR_EVIDENCE","elements":p["elements"],"iterations":p["iterations"],"expected":expected,"verified_bytes":total,"elapsed_seconds":elapsed,"nccl_version":str(torch.cuda.nccl.version()),"torch_version":str(torch.__version__),"cuda_version":str(torch.version.cuda),"gpu_model":str(torch.cuda.get_device_name(0)),"net_ib_channel_observed":ib,"socket_channel_observed":sock,"log_sha256":hashlib.sha256(raw).hexdigest(),"gpudirect_verified":False}

def run_node(envelope,node,output,ack):
    enforce_runtime_review()
    p=checked(envelope);need(ack=="approved-isolated-gpu-group" and p["source"]=="operator_inventory" and p["created_at"]<=time.time()<=p["expires_at"],"fresh nonfixture isolated group approval required")
    n=next((x for x in p["nodes"] if x["node"]==node),None);need(n is not None,"node not part of plan")
    validate_local(p,n);need(not Path(output).exists(),"new evidence output required")
    # No automatic retries; all children killed on first error or deadline.
    processes=[];end=time.monotonic()+p["timeout_seconds"];records=[]
    def terminate(*_):raise RuntimeError("operator stop")
    previous={sig:signal.signal(sig,terminate) for sig in (signal.SIGTERM,signal.SIGINT)}
    with tempfile.TemporaryDirectory(prefix="gf-native-nccl-") as td:
        try:
            planfile=Path(td)/"plan.json";write_new(planfile,envelope)
            for r in n["ranks"]:
                log=Path(td)/f"nccl-{r['rank']}.log";result=Path(td)/f"rank-{r['rank']}.json"
                cmd=[sys.executable,str(Path(__file__).resolve()),"rank","--plan",str(planfile),"--node",node,"--rank",str(r["rank"]),"--log",str(log),"--output",str(result)]
                proc=subprocess.Popen(cmd,env=rank_environment(p,n,r,log),stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
                processes.append((proc,result))
            while any(x.poll() is None for x,_ in processes):
                need(time.monotonic()<end,"native group deadline exceeded")
                need(all(x.poll() in (None,0) for x,_ in processes),"native rank failed")
                time.sleep(.1)
            need(all(x.returncode==0 for x,_ in processes),"native rank failed")
            records=[read(result) for _,result in processes]
        finally:
            for proc,_ in processes:
                if proc.poll() is None:
                    with contextlib.suppress(ProcessLookupError):os.killpg(proc.pid,signal.SIGKILL)
                proc.wait()
            for sig,handler in previous.items():signal.signal(sig,handler)
    out={"schema":SCHEMA,"node":node,"plan_sha256":envelope["plan_sha256"],"ranks":records}
    write_new(output,out)
    return out

def evidence(envelope,reports):
    p=checked(envelope);need(p["source"]=="operator_inventory","fixture cannot produce hardware evidence")
    roster={r["rank"]:(n["node"],r["gpu_uuid"]) for n in p["nodes"] for r in n["ranks"]}
    actual={};node_reports=set()
    for report in reports:
        need(report["schema"]==SCHEMA and report["plan_sha256"]==envelope["plan_sha256"] and report["node"] not in node_reports and any(n["node"]==report["node"] for n in p["nodes"]),"report identity mismatch")
        node_reports.add(report["node"])
        for r in report["ranks"]:
            rank=r["rank"];need(rank not in actual and roster.get(rank)==(report["node"],r["gpu_uuid"]) and r["node"]==report["node"] and r["schema"]==SCHEMA and r["plan_sha256"]==envelope["plan_sha256"] and r["scope"]=="LOCAL_REAL_EXECUTION_OPERATOR_EVIDENCE" and r["backend"]=="nccl","rank evidence mismatch")
            need(r["iterations"]==p["iterations"] and r["elements"]==p["elements"] and r["verified_bytes"]==p["iterations"]*p["elements"]*4 and r["expected"]==p["world_size"]*(p["world_size"]+1)/2 and type(r["elapsed_seconds"]) in (int,float) and math.isfinite(r["elapsed_seconds"]) and 0<r["elapsed_seconds"]<=p["timeout_seconds"]+5 and HEX.fullmatch(r["log_sha256"]) and r["gpudirect_verified"] is False,"collective evidence inconsistent")
            need(type(r["net_ib_channel_observed"]) is bool and type(r["socket_channel_observed"]) is bool and all(type(r[x]) is str and 0<len(r[x])<=128 for x in ("nccl_version","torch_version","cuda_version","gpu_model")),"rank telemetry malformed")
            actual[rank]=r
    need(set(actual)==set(roster) and len(node_reports)==len(p["nodes"]),"missing ranks/nodes")
    rdma=p["transport"]!="tcp"
    ib=rdma and all(any(r["node"]==n and r["net_ib_channel_observed"] for r in actual.values()) for n in node_reports) and not any(r["socket_channel_observed"] for r in actual.values())
    need(not rdma or ib,"required per-node NCCL IB channel evidence missing or fallback observed")
    return {"scope":"OPERATOR_COLLECTED_RANK_REPORTS_NOT_ATTESTED","group":p["name"],"world_size":p["world_size"],"nodes":len(node_reports),"verified_collective_bytes_per_rank":p["iterations"]*p["elements"]*4,"rank_report_consistency_passed":True,"nccl_ib_channel_reported":bool(ib),"gpu_execution_independently_verified":False,"rdma_physical_path_verified":False,"gpudirect_verified":False,"production_qualified":False}

def main(argv=None):
    q=argparse.ArgumentParser(description=__doc__);s=q.add_subparsers(dest="action",required=True)
    a=s.add_parser("plan");a.add_argument("--scenario",required=True);a.add_argument("--output")
    for name in ("reserve","render","release"):
        a=s.add_parser(name);a.add_argument("--plan",required=True);a.add_argument("--db",required=True)
        if name=="reserve":a.add_argument("--scenario",required=True)
        if name=="release":a.add_argument("--confirm",required=True)
        if name=="render":a.add_argument("--output")
    a=s.add_parser("run-node");a.add_argument("--plan",required=True);a.add_argument("--node",required=True);a.add_argument("--output",required=True);a.add_argument("--acknowledge",required=True)
    a=s.add_parser("rank");a.add_argument("--plan",required=True);a.add_argument("--node",required=True);a.add_argument("--rank",type=int,required=True);a.add_argument("--log",required=True);a.add_argument("--output",required=True)
    a=s.add_parser("evidence");a.add_argument("--plan",required=True);a.add_argument("--report",action="append",required=True)
    a=q.parse_args(argv)
    try:
        if a.action=="plan":out=plan(read(a.scenario))
        else:
            env=read(a.plan)
            if a.action=="reserve":out=reserve(a.db,env,read(a.scenario))
            elif a.action=="render":out=render(a.db,env)
            elif a.action=="release":out=release(a.db,env,a.confirm)
            elif a.action=="run-node":out=run_node(env,a.node,a.output,a.acknowledge)
            elif a.action=="rank":
                out=rank_execute(env,a.node,a.rank,a.log);write_new(a.output,out);return 0
            else:out=evidence(env,[read(x) for x in a.report])
        if a.action in ("plan","render") and a.output:write_new(a.output,out)
        print(json.dumps(out,indent=2));return 0
    except (ValueError,KeyError,TypeError,OSError,RuntimeError,sqlite3.Error,subprocess.SubprocessError,StopIteration,ImportError) as e:
        print("distributed operation rejected: "+type(e).__name__,file=sys.stderr);return 2

if __name__=="__main__":raise SystemExit(main())

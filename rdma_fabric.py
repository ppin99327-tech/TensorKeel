"""Read-only Linux RDMA inventory and topology-aware group planning.

No RDMA data path, native NCCL execution, GPU virtualization, workload launch,
device-plugin installation or Kubernetes mutations.
"""
import argparse
import csv
import ipaddress
import json
import math
import platform
import re
import shutil
import socket
import subprocess
import time
import uuid
from collections import defaultdict
from pathlib import Path

SCHEMA = "gf-fabric-v1"
TRANSPORTS = ("tcp", "infiniband", "rocev2")
MAX_GPUS = 128
MAX_NODES = 128
MAX_ENTRIES = 512
MAX_AGE_SECONDS = 900
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
PCI = re.compile(r"(?:0000)?([0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\.[0-7])\Z")
EXTENDED = re.compile(r"[a-z0-9][a-z0-9.-]{0,252}/[A-Za-z0-9][A-Za-z0-9_.-]{0,62}\Z")


def check(test, message):
    if not test:
        raise ValueError(message)


def name(value):
    check(isinstance(value, str) and NAME.fullmatch(value), "invalid identifier")
    return value


def integer(value, lo, hi):
    check(type(value) is int and lo <= value <= hi, "invalid integer")
    return value


def gpu_uuid(value):
    check(isinstance(value,str) and value.startswith("GPU-"), "physical GPU UUID required")
    try:return "GPU-"+str(uuid.UUID(value[4:]))
    except (ValueError,AttributeError):raise ValueError("invalid physical GPU UUID") from None


def read(path):
    try:
        with path.open("rt",encoding="utf-8") as f:
            value=f.read(4097)
        return value.strip() if len(value)<=4096 else None
    except (OSError,UnicodeError):
        return None


def entries(path, limit=MAX_ENTRIES):
    try:
        out=[]
        for p in path.iterdir():
            if len(out)>=limit:raise ValueError("inventory entry limit exceeded")
            out.append(p)
        return sorted(out,key=lambda p:p.name)
    except OSError:
        return []


def number(path, minimum=0):
    try:
        value=int(read(path))
        return value if minimum<=value<=10**9 else None
    except (TypeError,ValueError):
        return None


def pci_info(path):
    try:
        p=path.resolve(strict=True)
        bdf=PCI.fullmatch(p.name)
        return (bdf.group(1).lower() if bdf else None, number(p/"numa_node"))
    except OSError:
        return (None,None)


def rate_gbps(value):
    m=re.match(r"^([0-9]+(?:\.[0-9]+)?)\s*Gb/sec(?:\s|$)",value or "")
    if not m:return None
    rate=float(m.group(1))
    return rate if 0<rate<=100000 else None


def local_command(args):
    # Only fixed inventory-query commands are passed. Timeout & result-size cap.
    try:
        p=subprocess.run(args,capture_output=True,text=True,timeout=8,check=True)
        if len(p.stdout.encode())<=1024*1024:return p.stdout
    except (OSError,subprocess.SubprocessError,UnicodeError):
        pass
    return None


def discover(node, sysfs="/sys", *, fixture=False):
    """Observe local sysfs; fixture flag is mandatory when alternate root is used."""
    root=Path(sysfs)
    check(fixture or root==Path("/sys"),"nonstandard sysfs requires explicit fixture mode")
    check(fixture or platform.system()=="Linux","Linux sysfs inventory required")
    node=name(node)
    warnings=[]
    nics={}
    for iface in entries(root/"class/net"):
        if not NAME.fullmatch(iface.name):continue
        bdf,numa=pci_info(iface/"device")
        nics[iface.name]={"name":iface.name,"pci_bdf":bdf,"numa_node":numa,
                          "operstate":read(iface/"operstate"),"speed_mbps":number(iface/"speed"),
                          "mtu":number(iface/"mtu",1),"carrier":number(iface/"carrier")}
    ports=[]
    for hca in entries(root/"class/infiniband"):
        if not NAME.fullmatch(hca.name):continue
        bdf,numa=pci_info(hca/"device")
        for p in entries(hca/"ports"):
            if not p.name.isdigit():continue
            port_id=f"{hca.name}/{p.name}"
            layer=read(p/"link_layer");state=read(p/"state");phys=read(p/"phys_state")
            active=bool(state and re.fullmatch(r"4:\s*ACTIVE",state,re.I) and phys and re.fullmatch(r"5:\s*LinkUp",phys,re.I))
            gids=[];netdevs=set()
            for x in entries(p/"gids"):
                if not x.name.isdigit():continue
                try:nonzero=int(ipaddress.IPv6Address(read(x) or "::"))!=0
                except ValueError:nonzero=False
                typ=read(p/"gid_attrs/types"/x.name)
                iface=read(p/"gid_attrs/ndevs"/x.name)
                if iface in nics:netdevs.add(iface)
                # Never return GID/IP/MAC values.
                if nonzero:gids.append({"type":typ,"netdev":iface if iface in nics else None})
            roce=[g["netdev"] for g in gids if g["type"]=="RoCE v2" and g["netdev"] in nics
                  and nics[g["netdev"]]["operstate"]=="up" and nics[g["netdev"]]["carrier"]==1]
            transport="infiniband" if layer=="InfiniBand" and active and gids else (
                      "rocev2" if layer=="Ethernet" and active and roce else None)
            rate=rate_gbps(read(p/"rate"))
            ports.append({"id":port_id,"hca":hca.name,"port":int(p.name),"link_layer":layer,
                          "state":state,"physical_state":phys,"rate_gbps":rate,"pci_bdf":bdf,
                          "numa_node":numa,"netdevs":sorted(netdevs),
                          "valid_gid_count":len(gids),"rocev2_up_netdevs":sorted(set(roce)),
                          "local_transport":transport,
                          "local_capable":bool(transport and rate and bdf)})
            if len(ports)>MAX_ENTRIES:raise ValueError("RDMA port limit exceeded")
    gpus=[]
    tool={"rdma":"not_run_fixture" if fixture else "unavailable",
          "nvidia_smi":"not_run_fixture" if fixture else "unavailable"}
    if not fixture:
        if shutil.which("rdma"):
            data=local_command(["rdma","-j","link","show"])
            try:
                rows=json.loads(data or "null")
                check(isinstance(rows,list) and len(rows)<=MAX_ENTRIES,"invalid rdma output")
                tool["rdma"]={"status":"observed","link_records":len(rows)}
            except (ValueError,TypeError):tool["rdma"]="query_failed"
        if shutil.which("nvidia-smi"):
            data=local_command(["nvidia-smi","--query-gpu=uuid,pci.bus_id,name,memory.total",
                                "--format=csv,noheader,nounits"])
            try:
                rows=list(csv.reader((data or "").splitlines(),skipinitialspace=True))
                check(0<len(rows)<=MAX_GPUS,"GPU inventory absent or above limit")
                seen=set()
                for row in rows:
                    check(len(row)==4,"invalid GPU inventory")
                    u,b,m,mem=[str(x).strip() for x in row]
                    u=gpu_uuid(u);bdf=PCI.fullmatch(b)
                    check(bdf is not None and u not in seen,"duplicate GPU or invalid PCI address")
                    seen.add(u);bdf=bdf.group(1).lower();mem=integer(int(mem),1,1048576)
                    _,numa=pci_info(root/"bus/pci/devices"/bdf)
                    gpus.append({"gpu_uuid":u,"pci_bdf":bdf,"numa_node":numa,"model":m[:128],"memory_mib":mem})
                tool["nvidia_smi"]="observed"
            except (ValueError,TypeError):gpus=[];tool["nvidia_smi"]="query_failed"
    if not ports:warnings.append("No Linux RDMA ports visible; container/sysfs permissions may hide hardware.")
    if ports and not any(p["local_capable"] for p in ports):warnings.append("No active locally eligible transport observed.")
    if not gpus:warnings.append("No independently identified local NVIDIA GPU/NUMA topology.")
    return {"schema":SCHEMA,"source":"synthetic_fixture" if fixture else "linux_local_readonly",
            "observed_at":time.time(),"node":node,"nics":list(nics.values()),"ports":ports,"gpus":gpus,
            "tools":tool,"warnings":warnings,"rdma_data_path_verified":False,
            "peer_connectivity_verified":False,"gpudirect_verified":False}


def validate_inventory(nodes, now):
    check(isinstance(nodes,list) and 1<=len(nodes)<=MAX_NODES,"invalid inventory node count")
    result={};seen_gpu=set()
    for row in nodes:
        nid=name(row["node"]);check(nid not in result and row.get("schema")==SCHEMA,"duplicate node or schema mismatch")
        ts=row["observed_at"];check(type(ts) in (int,float) and math.isfinite(ts) and 0<=now-ts<=MAX_AGE_SECONDS,"stale or future inventory")
        check(row.get("source") in ("linux_local_readonly","operator_independent_linux","synthetic_fixture"),"inventory provenance required")
        ports={}
        check(isinstance(row["ports"],list) and len(row["ports"])<=MAX_ENTRIES,"invalid ports")
        for p in row["ports"]:
            pid=p["id"];check(isinstance(pid,str) and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}/[0-9]{1,6}",pid) and pid not in ports,"invalid or duplicate port")
            check(p.get("local_transport") in (None,"infiniband","rocev2"),"invalid observed transport")
            if p.get("local_capable") is True:
                check(p["local_transport"] in ("infiniband","rocev2") and type(p.get("rate_gbps")) in (int,float)
                      and math.isfinite(p["rate_gbps"]) and 0<p["rate_gbps"]<=100000
                      and isinstance(p.get("pci_bdf"),str) and PCI.fullmatch(p["pci_bdf"])
                      and re.fullmatch(r"4:\s*ACTIVE",p.get("state") or "",re.I)
                      and re.fullmatch(r"5:\s*LinkUp",p.get("physical_state") or "",re.I)
                      and type(p.get("valid_gid_count")) is int and p["valid_gid_count"]>0
                      and ((p["link_layer"]=="InfiniBand" and p["local_transport"]=="infiniband" and p["valid_gid_count"]>0)
                           or (p["link_layer"]=="Ethernet" and p["local_transport"]=="rocev2" and bool(p["rocev2_up_netdevs"]))),
                      "inconsistent positive local RDMA observation")
            if p.get("numa_node") is not None:integer(p["numa_node"],0,65535)
            ports[pid]=p
        gpus={}
        check(isinstance(row["gpus"],list),"invalid GPU inventory")
        for g in row["gpus"]:
            uid=gpu_uuid(g["gpu_uuid"])
            check(uid not in seen_gpu and len(seen_gpu)<MAX_GPUS,"duplicate GPU or more than 128 physical GPUs")
            seen_gpu.add(uid)
            if g.get("numa_node") is not None:integer(g["numa_node"],0,65535)
            gpus[uid]=g
        result[nid]={"ports":ports,"gpus":gpus,"source":row["source"]}
    return result


def _load_operator_inventory(path, *, now=None):
    """Read an operator-owned bounded JSON observation snapshot; fail closed.

    This validates consistency and freshness only, never treats file provenance
    as a cryptographic or physical attestation. No arbitrary fixture report is
    accepted by production UI/advisory use.
    """
    with open(path,"rb") as f:raw=f.read(4*1024*1024+1)
    check(len(raw)<=4*1024*1024,"inventory file exceeds size limit")
    def no_duplicate(pairs):
        out={}
        for k,v in pairs:
            check(k not in out,"duplicate JSON field")
            out[k]=v
        return out
    data=json.loads(raw,object_pairs_hook=no_duplicate,parse_constant=lambda _:(_ for _ in ()).throw(ValueError("non-finite value")))
    check(type(data) is dict and set(data)=={"inventories","approvals"},"inventory file requires inventories and approvals")
    now=time.time() if now is None else now
    reports=data["inventories"]
    inv=validate_inventory(reports,now)
    for r in reports:
        check(r["source"] in ("linux_local_readonly","operator_independent_linux"),"fixture inventory refused")
        check(set(r)=={"schema","source","observed_at","node","nics","ports","gpus","tools","warnings",
                      "rdma_data_path_verified","peer_connectivity_verified","gpudirect_verified"},"unexpected report fields")
        check(all(r[x] is False for x in ("rdma_data_path_verified","peer_connectivity_verified","gpudirect_verified")),
              "unsupported hardware verification claim")
        check(type(r["warnings"]) is list and len(r["warnings"])<=32 and all(isinstance(x,str) and len(x)<=512 for x in r["warnings"]),
              "invalid warnings")
        check(isinstance(r["tools"],dict) and set(r["tools"])=={"rdma","nvidia_smi"},"invalid tool summary")
        check(isinstance(r["tools"]["nvidia_smi"],str) and r["tools"]["nvidia_smi"] in ("observed","unavailable","query_failed"),"invalid GPU tool claim")
        tool=r["tools"]["rdma"]
        check((isinstance(tool,str) and tool in ("unavailable","query_failed")) or
              (type(tool) is dict and set(tool)=={"status","link_records"} and tool["status"]=="observed"
               and type(tool["link_records"]) is int and 0<=tool["link_records"]<=MAX_ENTRIES),"invalid RDMA tool claim")
        nics={}
        check(type(r["nics"]) is list and len(r["nics"])<=MAX_ENTRIES,"invalid NIC inventory")
        for n in r["nics"]:
            check(set(n)=={"name","pci_bdf","numa_node","operstate","speed_mbps","mtu","carrier"},"invalid NIC fields")
            nid=name(n["name"]);check(nid not in nics,"duplicate NIC");nics[nid]=n
            if n["pci_bdf"] is not None:check(isinstance(n["pci_bdf"],str) and PCI.fullmatch(n["pci_bdf"]),"invalid NIC PCI BDF")
            if n["numa_node"] is not None:integer(n["numa_node"],0,65535)
            for field in ("speed_mbps","mtu","carrier"):
                if n[field] is not None:integer(n[field],0,10**9)
            check(n["operstate"] is None or isinstance(n["operstate"],str) and len(n["operstate"])<=32,"invalid NIC state")
        for p in r["ports"]:
            check(set(p)=={"id","hca","port","link_layer","state","physical_state","rate_gbps","pci_bdf",
                           "numa_node","netdevs","valid_gid_count","rocev2_up_netdevs","local_transport","local_capable"},
                  "invalid port fields")
            check(p["id"]==f'{name(p["hca"])}/{integer(p["port"],1,65535)}',"port identity mismatch")
            check(type(p["local_capable"]) is bool,"invalid port capability")
            integer(p["valid_gid_count"],0,MAX_ENTRIES)
            check(all(p[x] is None or isinstance(p[x],str) and len(p[x])<=128 for x in ("link_layer","state","physical_state")),"invalid port state")
            check(p["pci_bdf"] is None or isinstance(p["pci_bdf"],str) and PCI.fullmatch(p["pci_bdf"]),"invalid port PCI BDF")
            check(p["rate_gbps"] is None or type(p["rate_gbps"]) in (int,float) and math.isfinite(p["rate_gbps"]) and 0<p["rate_gbps"]<=100000,"invalid rate")
            for k in ("netdevs","rocev2_up_netdevs"):
                check(type(p[k]) is list and len(p[k])<=MAX_ENTRIES and len(p[k])==len(set(p[k])) and all(x in nics for x in p[k]),"invalid port interface mapping")
            if p["local_transport"]=="rocev2":
                check(all(x in p["netdevs"] and nics[x]["carrier"]==1 and nics[x]["operstate"]=="up" for x in p["rocev2_up_netdevs"]),"RoCE NIC link inconsistent")
        for g in r["gpus"]:
            check(set(g)=={"gpu_uuid","pci_bdf","numa_node","model","memory_mib"},"invalid GPU fields")
            check(isinstance(g["pci_bdf"],str) and PCI.fullmatch(g["pci_bdf"]),"invalid GPU PCI BDF")
            check(isinstance(g["model"],str) and 0<len(g["model"])<=128 and not any(x in g["model"].lower() for x in ("fixture","synthetic","simulated")),"invalid GPU model")
            integer(g["memory_mib"],1,1048576)
    approvals=data["approvals"];seen=set()
    check(type(approvals) is list and len(approvals)<=MAX_NODES*MAX_ENTRIES,"invalid approvals")
    for a in approvals:
        check(type(a) is dict and set(a)=={"node","port","fabric_id","transport","approved"},"invalid approval fields")
        n=name(a["node"]);p=a["port"];name(a["fabric_id"])
        check(n in inv and p in inv[n]["ports"] and a["transport"] in ("infiniband","rocev2")
              and type(a["approved"]) is bool and (n,p) not in seen,"invalid or duplicate approval")
        seen.add((n,p))
    return data


def load_operator_inventory(path, *, now=None):
    """Validated operator file entry point for API/UI; never expose file paths."""
    try:return _load_operator_inventory(path,now=now)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError):
        raise ValueError("operator RDMA inventory missing, stale, fixture or malformed") from None


def plan_group(inventories, approvals, slots, request, *, now=None, kubernetes_nodes=None):
    """Read-only whole-GPU placement recommendation on operator-approved shared fabric.

    This is not gang scheduling or a data-plane reservation. A common fabric ID
    is a separately reviewed operator assertion, never inferred from interface names.
    """
    now=time.time() if now is None else now
    inv=validate_inventory(inventories,now)
    count=integer(request["gpus"],1,MAX_GPUS)
    profile=name(request["profile"]);trust=request["trust_domain"];check(trust=="" or isinstance(trust,str) and NAME.fullmatch(trust),"invalid trust domain")
    transport=request["transport"];check(transport in TRANSPORTS,"unsupported transport")
    fabric=name(request["fabric_id"]) if transport!="tcp" else None
    min_nodes=integer(request.get("min_nodes",1),1,count)
    max_nodes=integer(request.get("max_nodes",count),min_nodes,count)
    min_rate=request.get("min_rate_gbps",1)
    check(type(min_rate) in (int,float) and math.isfinite(min_rate) and 0<min_rate<=100000,"invalid link rate minimum")
    require_local=request.get("require_same_numa",False);check(type(require_local) is bool and (transport!="tcp" or not require_local),"invalid locality flag for requested transport")
    resource=request.get("rdma_resource")
    if resource is not None:check(transport!="tcp" and isinstance(resource,str) and EXTENDED.fullmatch(resource) and resource!="nvidia.com/gpu" and not resource.split("/")[0].endswith(("kubernetes.io","k8s.io")),"invalid extended resource")
    # Explicit review authorizes placement consideration only; no transport claim.
    approved={}
    check(isinstance(approvals,list) and len(approvals)<=MAX_NODES*MAX_ENTRIES,"invalid approvals")
    unique_approval=set()
    for a in approvals:
        nid=name(a["node"]);pid=a["port"];fid=name(a["fabric_id"]);kind=a["transport"]
        check(kind in ("infiniband","rocev2") and nid in inv and pid in inv[nid]["ports"],
              "unknown approved physical port")
        pair=(nid,pid)
        check(pair not in unique_approval,"duplicate physical port approval")
        unique_approval.add(pair)
        if a.get("approved") is True and fid==fabric and kind==transport:
            p=inv[nid]["ports"][pid]
            if p.get("local_capable") is True and p["local_transport"]==transport and p["rate_gbps"]>=min_rate:
                approved.setdefault(nid,[]).append(p)
    # Optional Kubernetes capacity is strictly an advertised quantity, not free
    # capacity. Actual admission still belongs to scheduler/device plugin.
    kube={}
    if resource:
        check(isinstance(kubernetes_nodes,dict) and isinstance(kubernetes_nodes.get("items"),list),"Kubernetes NodeList required for extended resource gate")
        for n in kubernetes_nodes["items"]:
            nid=name(n["metadata"]["name"]);check(nid not in kube,"duplicate Kubernetes node")
            raw=n.get("status",{}).get("allocatable",{}).get(resource,"0")
            check(isinstance(raw,str) and raw.isdigit(),"non-integral RDMA allocatable")
            gpu_raw=n.get("status",{}).get("allocatable",{}).get("nvidia.com/gpu","0")
            check(isinstance(gpu_raw,str) and gpu_raw.isdigit(),"non-integral GPU allocatable")
            hostname=n["metadata"].get("labels",{}).get("kubernetes.io/hostname")
            healthy=not n.get("spec",{}).get("unschedulable") and any(c.get("type")=="Ready" and c.get("status")=="True" for c in n.get("status",{}).get("conditions",[]))
            kube[nid]={"rdma":int(raw) if healthy and hostname else 0,
                       "gpu":int(gpu_raw) if healthy and hostname else 0,"hostname":hostname}
    eligible=defaultdict(list);seen=set();rejected=defaultdict(int)
    selected_port={}
    check(isinstance(slots,list) and len(slots)<=MAX_GPUS,"invalid slot count")
    if resource:
        # An advisory one-RDMA-resource-per-parent Pod must not silently
        # require two different HCA ports. Pick one candidate port per node,
        # maximizing locality for eligible GPU slots before placement.
        for nid,options in approved.items():
            gpu_nodes=[inv[nid]["gpus"].get(gpu_uuid(s["gpu_uuid"]),{}).get("numa_node") for s in slots
                       if s.get("node")==nid and s.get("state")=="ready" and s.get("profile")==profile
                       and s.get("trust_domain")==trust]
            selected_port[nid]=min(options,key=lambda p:(-sum(v is not None and v==p.get("numa_node") for v in gpu_nodes),-p["rate_gbps"],p["id"]))
    for s in slots:
        uid=gpu_uuid(s["gpu_uuid"]);nid=name(s["node"])
        check(uid not in seen and nid in inv and uid in inv[nid]["gpus"],"duplicate slot or GPU not independently inventoried on node")
        seen.add(uid)
        if s.get("state")!="ready" or s.get("profile")!=profile or s.get("trust_domain")!=trust:
            rejected["unavailable_or_profile_trust_mismatch"]+=1;continue
        g=inv[nid]["gpus"][uid]
        if transport=="tcp":
            p=None;local=False
        else:
            options=approved.get(nid,[])
            if not options:
                rejected["no_reviewed_active_fabric_port"]+=1;continue
            if resource and (kube.get(nid,{}).get("rdma",0)<1 or kube.get(nid,{}).get("gpu",0)<1):
                rejected["missing_advertised_rdma_resource"]+=1;continue
            p=selected_port[nid] if resource else min(options,key=lambda p:(not(g.get("numa_node") is not None and p.get("numa_node")==g["numa_node"]),-p["rate_gbps"],p["id"]))
            local=g.get("numa_node") is not None and p.get("numa_node")==g["numa_node"]
            if require_local and not local:
                rejected["numa_locality_unverified"]+=1;continue
        eligible[nid].append({"gpu_uuid":uid,"node":nid,"gpu_numa":g.get("numa_node"),
                              "nic_port":p["id"] if p else None,"nic_numa":p.get("numa_node") if p else None,
                              "same_numa":local if p else None,"rate_gbps":p["rate_gbps"] if p else None})
    # Exact cardinality feasibility with node count bounds and capacity.
    # Choose largest eligible capacities first (minimum node count consistent
    # with min_nodes), deterministic NUMA tie-break. Take one from each selected
    # node first, then fill; no split across unapproved fabrics.
    for nid in eligible:
        eligible[nid].sort(key=lambda x:(x["same_numa"] is not True,-(x["rate_gbps"] or 0),x["gpu_uuid"]))
        if resource:
            cap=kube[nid]["gpu"]
            rejected["exceeds_advertised_gpu_capacity"]+=max(0,len(eligible[nid])-cap)
            eligible[nid]=eligible[nid][:cap]
    ordered=sorted(eligible,key=lambda n:(-len(eligible[n]),-sum(x["same_numa"] is True for x in eligible[n]),n))
    chosen_nodes=[]
    for n in ordered[:max_nodes]:
        chosen_nodes.append(n)
        if len(chosen_nodes)>=min_nodes and sum(len(eligible[x]) for x in chosen_nodes)>=count:break
    feasible=len(chosen_nodes)>=min_nodes and len(chosen_nodes)<=count and sum(len(eligible[x]) for x in chosen_nodes)>=count
    placements=[]
    if feasible:
        placements=[eligible[n][0] for n in chosen_nodes]
        rest=sorted([x for n in chosen_nodes for x in eligible[n][1:]],key=lambda x:(x["same_numa"] is not True,-(x["rate_gbps"] or 0),x["node"],x["gpu_uuid"]))
        placements+=rest[:count-len(placements)]
    per_node={n:sum(x["node"]==n for x in placements) for n in chosen_nodes} if feasible else {}
    fixture=any(inv[n]["source"]=="synthetic_fixture" for n in inv)
    example=[]
    if resource and feasible:
        for n,num in per_node.items():
            # Example one trusted process/Pod per participating node, not a
            # gang scheduling guarantee or exact GPU/NIC device binding.
            req={"nvidia.com/gpu":str(num),resource:"1"}
            example.append({"node":n,"container_resources":{"requests":req,"limits":req},
                            "node_selector":{"kubernetes.io/hostname":kube[n]["hostname"]}})
    return {"schema":SCHEMA,"scope":"synthetic_fixture_plan" if fixture else "operator_inventory_plan",
            "requested_gpus":count,"requested_transport":transport,"fabric_id":fabric,
            "feasible_local_topology":feasible,"eligible_gpu_count":sum(map(len,eligible.values())),
            "eligible_nodes":len(eligible),"rejected":dict(rejected),"placements":placements,
            "selected_node_gpu_counts":per_node,"kubernetes_advisory":example,
            "rdma_data_path_verified":False,"peer_connectivity_verified":False,
            "gpudirect_verified":False,"distributed_execution_supported":False,
            "notes":["Local link capability and operator-reviewed fabric identity only; no inter-node connectivity, bandwidth, switch QoS, GPU direct or NCCL verification.",
                     "Whole-GPU group recommendation only; no gang lease, deployment, reservation or physical GPU partition. Kubernetes allocatable is not free capacity; resource-to-port mapping and admission must be independently verified."]}


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="mode")
    d=sub.add_parser("discover");d.add_argument("--node",default=socket.gethostname());d.add_argument("--sysfs",default="/sys");d.add_argument("--fixture",action="store_true")
    p=sub.add_parser("plan");p.add_argument("scenario")
    a=parser.parse_args(argv)
    try:
        if a.mode in (None,"discover"):r=discover(a.node,a.sysfs,fixture=a.fixture) if a.mode else discover(socket.gethostname())
        else:
            with open(a.scenario,encoding="utf-8") as f:s=json.load(f)
            r=plan_group(s["inventories"],s["approvals"],s["slots"],s["request"],kubernetes_nodes=s.get("kubernetes_nodes"))
        print(json.dumps(r,indent=2))
        return 0 if r.get("feasible_local_topology",True) else 2
    except (ValueError,KeyError,TypeError,OSError) as exc:parser.error(str(exc))


if __name__=="__main__":raise SystemExit(main())

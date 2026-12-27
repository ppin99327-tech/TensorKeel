"""Operator-owned bounded fabric observations, joined to live Hub inventory.
Read-only. No remote command execution, admission or distributed GPU reservation.
"""
import json
import math
import os
import stat
import time
from pathlib import Path
from broker import BrokerError
from rdma_fabric import validate_inventory, plan_group, load_operator_inventory

class FabricAdmin:
    def __init__(self, path, *, allow_fixture=False):
        self.path=Path(path).absolute()
        if not self.path.is_file() or self.path.is_symlink():
            raise ValueError("regular operator fabric inventory file required")
        self.allow_fixture=allow_fixture

    def _read(self,workers):
        try:
            fd=os.open(self.path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                os.close(fd);raise ValueError("not regular")
            if not self.allow_fixture:
                # Strict production parser reads and closes the already opened
                # descriptor, avoiding a second path lookup.
                d=load_operator_inventory(fd)
            else:
                with os.fdopen(fd,"rb") as f:raw=f.read(2*1024*1024+1)
                if len(raw)>2*1024*1024:raise ValueError("inventory exceeds data bound")
                d=json.loads(raw)
                if type(d) is not dict or set(d)!={"inventories","approvals"}:raise ValueError("invalid wrapper")
            valid=validate_inventory(d["inventories"],time.time())
            if not self.allow_fixture and any(n["source"]=="synthetic_fixture" for n in valid.values()):
                raise ValueError("synthetic observations prohibited")
            if not set(valid)<={w["node"] for w in workers}:raise ValueError("inventory refers to unenrolled node")
            if type(d["approvals"]) is not list or len(d["approvals"])>2048:raise ValueError("invalid approvals")
            return d,valid
        except (ValueError,OSError,TypeError,AttributeError,KeyError,OverflowError,RecursionError):
            raise BrokerError("fabric observation unavailable, stale or invalid; refresh operator inventory") from None

    def _slots(self,workers,valid):
        slots=[]
        for w in workers:
            # Use independent UUID inventory and the Hub's current lease/maintenance
            # snapshot. A placement plan NEVER reserves these slots.
            nid=w["node"];uid=w.get("physical_id")
            if nid not in valid or not isinstance(uid,str):continue
            uid=uid.lower()
            matches={k.lower():k for k in valid[nid]["gpus"]}
            if uid not in matches:continue
            state="ready" if (w.get("state")=="ready" and w.get("backend") in ("cuda","vllm") and not w.get("drained") and not w.get("software_slice_layout") and w.get("capacity_bytes",0)>0 and w.get("telemetry") and isinstance(w.get("telemetry_age_s"),(int,float)) and 0<=w["telemetry_age_s"]<=15) else "unavailable"
            slots.append({"gpu_uuid":matches[uid],"node":nid,"state":state,"profile":w["profile"],"trust_domain":w["trust_domain"]})
        return slots

    def status(self,summary):
        out={"enabled":True,"control_transport":"HTTPS/IP","native_rdma":False,"peer_connectivity_verified":False,"nodes":[],"profiles":[],"fabrics":[],"stale":False}
        try:d,valid=self._read(summary["workers"])
        except BrokerError:
            out["stale"]=True;return out
        def safe(x):
            return str(x)[:128] if isinstance(x,(str,int,float,bool)) else None
        def rate(x,maximum=100000):
            return x if type(x) in (int,float) and math.isfinite(x) and 0<=x<=maximum else None
        for n in d["inventories"]:
            # No raw unbounded nested sysfs/CLI content in response.
            ports=[{"id":safe(p.get("id")),"link_layer":safe(p.get("link_layer")),"rate_gbps":rate(p.get("rate_gbps")),"state":safe(p.get("state")),"numa_node":safe(p.get("numa_node")),"local_transport":safe(p.get("local_transport")),"local_capable":p.get("local_capable") is True} for p in n["ports"]]
            nics=[{"name":safe(p.get("name")),"state":safe(p.get("operstate")),"speed_mbps":rate(p.get("speed_mbps"),1000000000),"mtu":safe(p.get("mtu")),"numa_node":safe(p.get("numa_node"))} for p in n.get("nics",[])[:64] if type(p) is dict] if type(n.get("nics")) is list else []
            out["nodes"].append({"node":n["node"],"observed_at":n["observed_at"],"source":n["source"],"gpus":len(valid[n["node"]]["gpus"]),"ports":ports,"nics":nics})
        for s in self._slots(summary["workers"],valid):
            if s["state"]=="ready":
                pair={"profile":s["profile"],"trust_domain":s["trust_domain"]}
                if pair not in out["profiles"]:out["profiles"].append(pair)
        for a in d["approvals"]:
            if type(a) is dict and a.get("approved") is True and a.get("transport") in ("infiniband","rocev2") and isinstance(a.get("fabric_id"),str) and len(a["fabric_id"])<=128:
                pair={"fabric_id":a["fabric_id"],"transport":a["transport"]}
                if pair not in out["fabrics"]:out["fabrics"].append(pair)
        return out

    def plan(self,summary,request):
        d,valid=self._read(summary["workers"])
        try:
            return plan_group(d["inventories"],d["approvals"],self._slots(summary["workers"],valid),request,kubernetes_nodes=d.get("kubernetes_nodes"))
        except (ValueError,OSError,TypeError,AttributeError,KeyError,OverflowError,RecursionError):
            raise BrokerError("invalid placement plan or fabric approval") from None

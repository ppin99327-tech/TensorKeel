"""Optional trusted enrollment coordinator or read-only reviewed snapshot.
Never treats an inventory registration as a physical attestation or scheduler admission.
"""
import hashlib,json,os,re,stat,time
from pathlib import Path
import node_enrollment as ne
from broker import BrokerError
from node_admission import NodeAdmission
def clean_snapshot(s):
    if type(s) is not dict or s.get("scope")!="REVIEWED_NODE_INVENTORY_NOT_SCHEDULED" or s.get("physical_hardware_proven") is not False or s.get("eligible_for_scheduling") is not False or type(s.get("nodes")) is not list or len(s["nodes"])>128:
        raise ValueError("invalid operator inventory snapshot")
    seen=set();devices=set();out=[]
    for n in s["nodes"]:
        if type(n) is not dict or not ne.node_ok(n.get("node_id")) or n["node_id"] in seen or n.get("eligible_for_scheduling") is not False or n.get("physical_hardware_proven") is not False:raise ValueError("invalid node record")
        r=n["report"];ne.validate_report(r)
        if r["node_id"]!=n["node_id"] or r["revision"]!=n["revision"] or hashlib.sha256(ne.canonical(r)).hexdigest()!=n["plan_sha256"]:raise ValueError("invalid inventory digest")
        seen.add(n["node_id"])
        for d in r["devices"]:
            if d["uuid"] in devices:raise ValueError("duplicate inventory UUID")
            devices.add(d["uuid"])
        out.append({"node_id":n["node_id"],"revision":n["revision"],"registered_at":n["registered_at"],"plan_sha256":n["plan_sha256"],"report":r,
                    "eligible_for_scheduling":False,"physical_hardware_proven":False,"age_seconds":max(0,time.time()-r["collected_at"])})
    if len(devices)>128 or s.get("total_devices")!=len(devices):raise ValueError("inventory cardinality mismatch")
    return {"enabled":True,"nodes":out,"total_devices":len(devices),"eligible_for_scheduling":False,"physical_hardware_proven":False,"scope":s["scope"]}

class NodeAdmin:
    def __init__(self,*,registry=None,operator_env=None,snapshot_path=None,admission_policy=None):
        if bool(registry)==bool(snapshot_path):raise ValueError("select local coordinator or snapshot")
        self.registry=registry;self.snapshot_path=Path(snapshot_path).absolute() if snapshot_path else None;self.operators=operator_env or {}
        self.admission=NodeAdmission(registry,admission_policy) if registry else None
        if registry:
            if not self.operators or len(self.operators)>128:raise ValueError("trusted mapped enrollment operator keys required")
            for actor,k in self.operators.items():
                if not ne.actor_ok(actor) or not isinstance(k,str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}",k):raise ValueError("invalid operator mapping")
                ne.key_from_env(k)
    def status(self):
        try:
            if self.registry:s=self.registry.snapshot()
            else:
                fd=os.open(self.snapshot_path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
                with os.fdopen(fd,"rb") as f:
                    st=os.fstat(f.fileno())
                    if not stat.S_ISREG(st.st_mode) or st.st_size>4*1024*1024 or st.st_mode&0o022:raise ValueError("trusted bounded snapshot required")
                    s=json.loads(f.read(4*1024*1024+1))
            return {**clean_snapshot(s),"coordinator_enabled":bool(self.registry),"operators":sorted(self.operators),"admission":self.admission.snapshot() if self.admission else {"scope":"READ_ONLY_NO_ADMISSION_AUTHORITY","nodes":[],"eligible_for_scheduling":False}}
        except (OSError,ValueError,TypeError,KeyError,RecursionError,OverflowError)+ne.SQLITE_ERRORS:
            return {"enabled":True,"nodes":[],"total_devices":0,"invalid_snapshot":True,"coordinator_enabled":bool(self.registry),"eligible_for_scheduling":False}
    def submit(self,body):
        if not self.registry:raise BrokerError("read-only enrollment snapshot")
        try:
            action=body["action"]
            if action=="challenge":
                if set(body)!={"action","node_id","revision","operator"} or body["operator"] not in self.operators:raise ValueError("unreviewed operator")
                return self.registry.issue(body["node_id"],body["revision"],body["operator"])
            if action=="register":
                if set(body)!={"action","envelope"}:raise ValueError("unexpected enrollment fields")
                e=body["envelope"];operator=e["challenge"]["operator"]
                if operator not in self.operators:raise ValueError("unreviewed operator")
                return self.registry.register(e,ne.key_from_env(self.operators[operator]))
            if action=="admission-challenge":
                if set(body)!={"action","node_id","revision","operator","decision"} or body["operator"] not in self.operators:raise ValueError("unreviewed admission operator")
                return self.admission.issue(body["node_id"],body["revision"],body["decision"],body["operator"])
            if action=="admission-transition":
                if set(body)!={"action","envelope"}:raise ValueError("unexpected admission fields")
                e=body["envelope"];operator=e["challenge"]["operator"]
                if operator not in self.operators:raise ValueError("unreviewed admission operator")
                return self.admission.transition(e,ne.key_from_env(self.operators[operator]))
            raise ValueError("unsupported enrollment operation")
        except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError)+ne.SQLITE_ERRORS:
            raise BrokerError("node enrollment rejected; verify signed inventory, revision and operator challenge") from None
    def close(self):
        if self.registry:self.registry.close()

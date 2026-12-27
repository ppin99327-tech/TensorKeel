"""Read-only coordinator journal projection for the admin console."""
import json,os,stat
from pathlib import Path
from serving_controller import validate_controller,current
from serving_launch import LaunchJournal
def read_private(path):
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    with os.fdopen(fd,"rb") as f:
        st=os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_uid!=os.geteuid() or st.st_mode&0o077 or st.st_size>16*1024*1024:raise ValueError("private bounded controller journal required")
        return json.load(f)
class CoordinatorStatus:
    def __init__(self,controller=None,launch_root=None):
        self.controller=Path(controller).absolute() if controller else None
        self.launch_root=Path(launch_root).absolute() if launch_root else None
    def status(self):
        out={"enabled":True,"controllers":[],"launches":[],"scope":"read-only coordinator journals; not live GPU attestation"}
        if self.controller:
            try:
                s=validate_controller(read_private(self.controller));w=s["wave"]
                out["controllers"].append({"service":current(s)["name"],"controller_id":s["controller_id"],"mode":s["mode"],"revision":s["revision"],"fence":s["fence"],"generation":s["lifecycle"]["generation"],"replicas":current(s)["replicas"],"hold":s["hold"]["reason"] if s["hold"] else None,"phase":w["phase"] if w else "idle","wave_replica":w["replica"] if w else None,"last_observed_at":s["last_observed_at"]})
            except (ValueError,OSError,TypeError,KeyError,RecursionError):out["controller_unavailable"]=True
        if self.launch_root:
            try:
                j=LaunchJournal(self.launch_root);paths=sorted(self.launch_root.glob("*.json"))
                if len(paths)>128:raise ValueError("too many launch journals")
                for path in paths:
                    st=j.read(path.stem);p=st["plan"]
                    out["launches"].append({"service":p["launch_id"],"replica":p["replica"],"artifact_id":p["artifact_id"],"phase":st["phase"],"revision":st["revision"],"updated_at":st["updated_at"],"reason":st["details"].get("reason")})
            except (ValueError,OSError,TypeError,KeyError,RecursionError):out["launch_unavailable"]=True
        return out

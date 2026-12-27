"""Bounded, read-only NVIDIA inventory. No driver interception or slicing."""
import csv,re,subprocess
from broker import BrokerError
FIELDS="uuid,name,driver_version,memory.total,memory.free,temperature.gpu,utilization.gpu,mig.mode.current"
UUID=re.compile(r"GPU-[0-9a-fA-F-]{36}")
def validate(report,physical):
    if not isinstance(report,dict):raise BrokerError("telemetry object required")
    if report.get("uuid","").lower()!=physical.lower():raise BrokerError("GPU telemetry identity mismatch")
    out={"uuid":physical,"source":"worker-reported nvidia-smi"}
    for k in ("model","driver","mig"):
        v=report.get(k)
        if not isinstance(v,str) or not 1<=len(v)<=128:raise BrokerError("invalid GPU telemetry")
        out[k]=v
    if out["mig"].lower() not in ("disabled","n/a","[n/a]","not supported","[not supported]"):raise BrokerError("MIG enabled or unknown")
    for k in ("total_mib","free_mib","temperature_c","util_pct"):
        v=report.get(k)
        if type(v) is not int or not 0<=v<=1048576:raise BrokerError("invalid GPU telemetry metric")
        out[k]=v
    if not 0<out["total_mib"] or out["free_mib"]>out["total_mib"] or out["temperature_c"]>125 or out["util_pct"]>100:raise BrokerError("invalid GPU telemetry bounds")
    if "software_slice_status" in report:
        raw=report["software_slice_status"]
        if type(raw) is not dict or not 1<=len(raw)<=16:raise BrokerError("invalid slice lifecycle telemetry")
        out["software_slice_status"]={}
        for k,v in raw.items():
            if not isinstance(k,str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}",k) or type(v) is not dict or set(v)!={"state","generation","last_error"} or v["state"] not in ("cold","starting","ready","busy","failed","blocked") or type(v["generation"]) is not int or not 0<=v["generation"]<=10**9 or v["last_error"] not in (None,"startup_failed","engine_execution_failed","process_group_unconfirmed"):
                raise BrokerError("invalid slice lifecycle entry")
            out["software_slice_status"][k]=v
    return out
def parse(output):
    rows=list(csv.reader(output.splitlines(),skipinitialspace=True))
    if len(rows)!=1 or len(rows[0])!=8:raise RuntimeError("exactly one visible physical GPU required")
    uid,model,driver,total,free,temp,util,mig=[x.strip() for x in rows[0]]
    if not UUID.fullmatch(uid):raise RuntimeError("physical NVIDIA UUID required")
    return validate(dict(uuid=uid,model=model,driver=driver,total_mib=int(total),free_mib=int(free),temperature_c=int(temp),util_pct=int(util),mig=mig),uid)
def discover():
    p=subprocess.run(["nvidia-smi","--query-gpu="+FIELDS,"--format=csv,noheader,nounits"],text=True,capture_output=True,timeout=5,check=True)
    return parse(p.stdout)

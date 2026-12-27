"""Local UI demo ONLY. 128 synthetic GPU records and historical samples; no GPU hardware.
Starts a disposable in-memory Hub, loopback only, random temporary token."""
import argparse,uuid,hashlib,json,time,secrets
from pathlib import Path
from hub import Hub,Policy,WorkerPolicy,OrgPolicy
from deploy.inventory import generate
from gateway import create_server
ROOT=Path(__file__).resolve().parent
def serve(h,port):
    token=secrets.token_urlsafe(32)
    s=create_server(h,{hashlib.sha256(token.encode()).digest():("admin","demo","SIMULATION ONLY")},"127.0.0.1",port)
    print("SIMULATION ONLY — synthetic GPU records, no real cards",flush=True)
    print(f"Open http://127.0.0.1:{s.server_port}/ and paste temporary demo token: {token}",flush=True)
    try:s.serve_forever()
    finally:s.server_close()

def model_slice_demo(port):
    # A real Hub plus synthetic two-model inventory; never starts an engine.
    from software_slices import parse_layout
    raw=json.loads((ROOT/"deploy/software-slices.heterogeneous-layout.example.json").read_text())
    layout=parse_layout(raw,"vllm");gpu="GPU-"+str(uuid.UUID(int=100))
    tenants={p.tenant:Policy(1,8,10**9,100000,(p.profile,),software_slice_only=True) for p in layout.slices}
    workers={"SIMULATION-model-parent":WorkerPolicy("SIMULATION-model-node",gpu,layout.slices[0].profile,10**9,8,backend="vllm",engine_revision="simulation-only",software_slices=raw)}
    estimators={profile:lambda payload:("fixture",65536,1) for profile in layout.profiles}
    h=Hub(":memory:",tenants,workers,estimators=estimators)
    try:
        report=dict(uuid=gpu,model="SIMULATION model slices",driver="simulated",mig="Disabled",total_mib=layout.device_total_mib,free_mib=layout.reserve_mib,temperature_c=50,util_pct=20,
            software_slice_status={p.id:{"state":"ready" if i==0 else "blocked","generation":i+1,"last_error":None if i==0 else "process_group_unconfirmed"} for i,p in enumerate(layout.slices)})
        h.register("SIMULATION-model-parent",str(uuid.uuid4()),gpu,report,slice_layout_sha256=layout.digest)
        h.record_monitor()
        serve(h,port)
    finally:h.close()

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--port",type=int,default=8090);p.add_argument("--model-slices",action="store_true",help="synthetic two-model inventory, no inference");a=p.parse_args()
    if not 0<=a.port<=65535:p.error("port must be 0..65535 (0 selects a free loopback port)")
    if a.model_slices:
        model_slice_demo(a.port);return
    inv=json.loads((ROOT/"deploy/inventory.128.simulation.json").read_text())
    conf=generate(inv,allow_simulation=True)
    tenants={}
    for name,raw in conf["tenants"].items():
        v=dict(raw);v.pop("token_env");v["profiles"]=tuple(v["profiles"]);v["organization"]="SIMULATION division";tenants[name]=Policy(**v)
    workers={}
    for name,raw in conf["workers"].items():
        v=dict(raw);v.pop("token_env");workers[name]=WorkerPolicy(**v)
    now=[time.time()-5*60];h=Hub(":memory:",tenants,workers,clock=lambda:now[0],organizations={"SIMULATION division":OrgPolicy(512,128,2**31,10**7)})
    nodes={n["node"]:n for n in inv["nodes"]}
    try:
        for minute in range(6):
            for i,(wid,w) in enumerate(workers.items()):
                u=w.allowed_uuids[i%8];m=nodes[w.node];total=m["total_mib_fixture"]
                report=dict(uuid=u,model="SIMULATION "+m["model_fixture"],driver="simulated",mig="Disabled",total_mib=total,free_mib=int(total*(.75-.03*minute)),temperature_c=48+minute+(i%5),util_pct=25+minute*4+i%12)
                h.register(wid,str(uuid.uuid4()),u,report)
            h.record_monitor()
            if minute<5:now[0]+=60
        for node in list(nodes)[-2:]:h.node_maintenance(node,True,"SIMULATED maintenance","SIMULATION preview")
        serve(h,a.port)
    finally:h.close()
if __name__=="__main__":main()

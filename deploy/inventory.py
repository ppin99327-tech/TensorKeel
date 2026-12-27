"""Build explicit authorized GPU slot config from operator-approved physical inventory.
No cluster discovery calls or writes. Example UUIDs are simulated, never deploy them.
"""
import argparse,json,re,uuid
def generate(inventory,min_gpus=1,allow_simulation=False):
    if inventory.get('simulation_only') and not allow_simulation:raise ValueError('simulation inventory; explicitly allow offline rendering only')
    if type(min_gpus) is not int or min_gpus<1:raise ValueError("invalid minimum capacity")
    workers={};seen_nodes=set();seen=set()
    for node in inventory["nodes"]:
        name=node["node"]
        if not isinstance(name,str) or not re.fullmatch(r"[a-z0-9]([a-z0-9.-]*[a-z0-9])?",name) or len(name)>253 or name in seen_nodes:raise ValueError("invalid or duplicate node name")
        seen_nodes.add(name)
        ids=node["uuids"]
        if not isinstance(ids,list) or not ids:raise ValueError("missing node inventory")
        normalized=[]
        for u in ids:
            if not isinstance(u,str) or not re.fullmatch(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}",u):raise ValueError("full NVIDIA GPU UUID required")
            v="GPU-"+str(uuid.UUID(u[4:]))
            if v in seen:raise ValueError("duplicate physical GPU across inventory")
            seen.add(v);normalized.append(v)
        for i in range(len(normalized)):
            slot=f"n{len(seen_nodes):03d}-g{i+1:02d}"
            workers[slot]={"token_env":"GPU_SLOT_"+slot.upper().replace("-","_"),"node":name,"physical_id":"auto","allowed_uuids":normalized,"engine_revision":node.get("engine_revision","unversioned"),"trust_domain":node.get("trust_domain",""),"rack":node.get("rack",""),"power_domain":node.get("power_domain",""),"backend":"cuda","profile":"matmul","batch_bytes":node.get("batch_bytes",64*1024**2),"batch_size":node.get("batch_size",4),"min_free_mib":node.get("min_free_mib",256),"max_temperature_c":node.get("max_temperature_c",85),"rate_yuan_hour":node.get("rate_yuan_hour",0)}
    if len(workers)<min_gpus:raise ValueError(f"{len(workers)} GPUs below required {min_gpus}")
    return {"simulation_only":bool(inventory.get("simulation_only")),"admin_token_env":"ADMIN_TOKEN","metrics_token_env":"METRICS_TOKEN","tenants":inventory["tenants"],"workers":workers}
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--inventory",required=True);p.add_argument("--min-gpus",type=int,default=1);p.add_argument("--allow-simulation",action="store_true");a=p.parse_args()
    print(json.dumps(generate(json.load(open(a.inventory)),a.min_gpus,a.allow_simulation),indent=2))

"""Produce explicit inventory values for the Helm chart; never creates credentials."""
import argparse,json
from pathlib import Path
if __package__:from .pool import make_pool
else:from pool import make_pool
if __package__:from .ha import ha_pool
else:from ha import ha_pool

def render(config,namespace,image,secret,worker_image=None,pg_secret=None,pg_reuse_seconds=0):
    if pg_reuse_seconds and not pg_secret:raise ValueError("PG reuse requires external PG secret")
    if config.get("simulation_only"):raise ValueError("simulation inventory cannot install")
    m=(ha_pool(namespace,image,worker_image or image,config,secret,pg_secret,pg_reuse_seconds=pg_reuse_seconds) if pg_secret else make_pool(namespace,image,config,secret,worker_image))
    objects=m["items"];seen=set()
    for o in objects:
        key=(o["kind"],o["metadata"]["name"])
        if key in seen or o["metadata"]["namespace"]!=namespace:raise ValueError("duplicate or wrong namespace")
        seen.add(key)
    return {"objects":objects}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--config",required=True);p.add_argument("--namespace",required=True);p.add_argument("--image",required=True);p.add_argument("--secret",required=True);p.add_argument("--worker-image");p.add_argument("--pg-secret");p.add_argument("--pg-reuse-seconds",type=int,default=0);a=p.parse_args()
    print(json.dumps(render(json.loads(Path(a.config).read_text()),a.namespace,a.image,a.secret,a.worker_image,a.pg_secret,a.pg_reuse_seconds),indent=2))

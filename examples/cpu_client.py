"""Small authenticated job API example for the disposable local CPU lab.

Use an ephemeral tenant token from python3 quickstart.py --serve.
No external endpoint, GPU, API key in command arguments, or third-party library.
"""
import argparse
import getpass
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        raise ValueError("example never follows redirects")

def endpoint(url):
    p=urllib.parse.urlsplit(url)
    if p.scheme!="http" or p.hostname!="127.0.0.1" or not p.port or p.username or p.password or p.path not in ("","/") or p.query or p.fragment:
        raise ValueError("use the loopback URL printed by the CPU lab")
    return f"http://127.0.0.1:{p.port}"

def run(url,token,idem=None):
    base=endpoint(url)
    if not token or "\n" in token or "\r" in token:raise ValueError("temporary tenant token required")
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    def call(path,body=None,key=None):
        headers={"Authorization":"Bearer "+token}
        if body is not None:headers["Content-Type"]="application/json"
        if key:headers["Idempotency-Key"]=key
        req=urllib.request.Request(base+path,headers=headers,
                     data=json.dumps(body).encode("utf-8") if body is not None else None)
        with opener.open(req,timeout=4) as response:return json.load(response)
    body={"profile":"matmul","payload":{"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}}
    idem=idem or str(uuid.uuid4())
    job=call("/v1/jobs",body,idem)
    jid=str(uuid.UUID(job["id"]))
    if call("/v1/jobs",body,idem)["id"]!=jid:raise RuntimeError("idempotency receipt mismatch")
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        result=call("/v1/jobs/"+jid)
        if result["status"]=="succeeded":
            if result["result"]!=[[19,22],[43,50]]:raise RuntimeError("incorrect CPU result")
            return {"job_id":jid,"status":"succeeded","result":result["result"],"idempotency_verified":True,"scope":"LOCAL_CPU_LAB_ONLY"}
        if result["status"] not in ("queued","running"):raise RuntimeError("job did not complete")
        time.sleep(.2)
    raise RuntimeError("job timed out")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--url",required=True,help="loopback URL printed by quickstart.py --serve")
    p.add_argument("--token-env",default="GF_DEMO_TENANT_TOKEN",help="optional environment variable containing the temporary tenant token; otherwise prompt")
    a=p.parse_args()
    try:print(json.dumps(run(a.url,os.environ.get(a.token_env) or getpass.getpass("Temporary tenant token: ")),indent=2))
    except urllib.error.HTTPError as e:p.exit(2,"local CPU example HTTP status "+str(e.code)+": check lab URL and tenant token\n")
    except (RuntimeError,ValueError,OSError,EOFError) as e:p.exit(2,"local CPU example failed: "+type(e).__name__+"\n")

"""Operator client for guarded Worker rollout receipts, not a deployer."""
import argparse,json,os,sys,urllib.request,urllib.error
from pathlib import Path
from worker import Client
from api_contract import validate,obj,STRING,LONG,BOOL
from disaster import strict_json
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["status","begin","complete"]);p.add_argument("--hub",required=True)
    p.add_argument("--token-env",default="GPU_FABRIC_ROLLOUT_TOKEN");p.add_argument("--ca-file")
    p.add_argument("--private-test-http",action="store_true")
    p.add_argument("--body",help="private JSON file, required for begin/complete")
    a=p.parse_args();token=os.environ.get(a.token_env,"")
    if len(token)<16:p.error("operator token must be injected in the environment")
    try:
        client=Client(a.hub,token,a.private_test_http,a.ca_file)
        if a.action=="status":
            if a.body:raise ValueError("status takes no body")
            r=urllib.request.Request(client.url+"/admin/rollout",headers={"Authorization":"Bearer "+token})
            with client.opener.open(r,timeout=8) as res:result=json.loads(res.read(2*1024*1024))
        else:
            if not a.body:raise ValueError("explicit operator JSON body required")
            data=strict_json(Path(a.body).read_text())
            common={"worker":STRING,"rollout_id":STRING,"reason":LONG}
            fields={**common,"expected_session":STRING,"minimum_remaining":{"type":"integer","minimum":1,"maximum":127}} if a.action=="begin" else {**common,"new_session":STRING,"old_process_stopped":BOOL,"accept_unknown_departure":BOOL}
            validate(data,obj(fields))
            result=client.post("/admin/rollout-"+a.action,data)
        print(json.dumps(result,indent=2,ensure_ascii=False))
    except urllib.error.HTTPError as exc:
        # The gateway body is a reviewed operator error, but never print raw
        # transport/headers/request secrets. Leave mutation retries explicit.
        print(f"rollout request rejected (HTTP {exc.code}); check status and reviewed request",file=sys.stderr);raise SystemExit(1) from None
    except Exception:
        print("rollout result unavailable; inspect status/receipt before retrying same ID",file=sys.stderr);raise SystemExit(1) from None
if __name__=="__main__":main()

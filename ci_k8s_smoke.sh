#!/usr/bin/env bash
# ONLY run on a disposable kind cluster with explicit context. No external deployment.
set -euo pipefail
[[ "$(kubectl config current-context)" == "kind-gf-ci" ]]
kubectl create namespace gf-ci
# Test-only random values, not committed to files or displayed.
eval "$(python3 - <<'PY'
import secrets
for n in ("ADMIN_TOKEN","RESEARCH_TOKEN","INFERENCE_TOKEN","WORKER_A_TOKEN","WORKER_B_TOKEN"):
    print(f"export {n}={secrets.token_hex(32)}")
PY
)"
kubectl -n gf-ci create secret generic gf-tokens \
  --from-literal="ADMIN_TOKEN=$ADMIN_TOKEN" --from-literal="RESEARCH_TOKEN=$RESEARCH_TOKEN" \
  --from-literal="INFERENCE_TOKEN=$INFERENCE_TOKEN" --from-literal="WORKER_A_TOKEN=$WORKER_A_TOKEN" \
  --from-literal="WORKER_B_TOKEN=$WORKER_B_TOKEN"
tmp=$(mktemp -d)
pid=""
trap 'if [[ -n "$pid" ]]; then kill "$pid" || true; fi; rm -f "$tmp/values.json" "$tmp/delayed.json" "$tmp/port.log"; rmdir "$tmp"' EXIT
python3 deploy/helm_values.py --config cluster.example.json --namespace gf-ci --image gpu-fabric:ci --secret gf-tokens > "$tmp/values.json"
helm lint charts/gpu-fabric -n gf-ci -f "$tmp/values.json"
helm template gpu-fabric charts/gpu-fabric -n gf-ci -f "$tmp/values.json" | kubectl apply --dry-run=server -f -
# Explicitly delay the Hub during real deployment to exercise Worker startup retry.
python3 - "$tmp/values.json" "$tmp/delayed.json" <<'PYHUB'
import json,sys
v=json.load(open(sys.argv[1]))
h=[o for o in v["objects"] if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-hub"]
assert len(h)==1
h[0]["spec"]["replicas"]=0
with open(sys.argv[2],"w") as f:json.dump(v,f)
PYHUB
helm install gpu-fabric charts/gpu-fabric -n gf-ci -f "$tmp/delayed.json"
kubectl -n gf-ci rollout status deployment/gf-worker-a --timeout=60s
kubectl -n gf-ci rollout status deployment/gf-worker-b --timeout=60s
sleep 8
for name in gf-worker-a gf-worker-b; do
  kubectl -n gf-ci logs deployment/$name | grep -F 'Hub unavailable during registration; retrying the same session'
done
helm upgrade gpu-fabric charts/gpu-fabric -n gf-ci -f "$tmp/values.json" --wait --timeout 5m
kubectl -n gf-ci port-forward svc/gf-hub 18090:8090 > "$tmp/port.log" 2>&1 &
pid=$!
python3 - <<'PY'
import json,os,time,urllib.request
base="http://127.0.0.1:18090"
def call(path,body=None,token="RESEARCH_TOKEN"):
    req=urllib.request.Request(base+path,data=json.dumps(body).encode() if body else None,headers={"Authorization":"Bearer "+os.environ[token],"Content-Type":"application/json","Idempotency-Key":"kind-ci-job"})
    with urllib.request.urlopen(req,timeout=3) as f:return json.load(f)
for i in range(30):
    try:call("/readyz");break
    except OSError:time.sleep(1)
else:raise RuntimeError("Hub unavailable")
for i in range(30):
    peers=call("/admin/summary",token="ADMIN_TOKEN")["workers"]
    if len(peers)==2 and all(p["state"]=="ready" for p in peers):break
    time.sleep(1)
else:raise RuntimeError("Both Workers did not register")
print("Both workers registered after delayed Hub startup")
j=call("/v1/jobs",{"profile":"matmul","payload":{"op":"matmul","a":[[2]],"b":[[3]]}})["id"]
for i in range(60):
    r=call("/v1/jobs/"+j)
    if r["status"]=="succeeded":
        assert r["result"]==[[6]]
        print("Kubernetes CPU smoke passed");break
    if r["status"] not in ("queued","running"):raise RuntimeError(r["status"])
    time.sleep(1)
else:raise RuntimeError("worker timed out")
PY
# Assert not just Running but zero startup backoffs/restarts.
kubectl -n gf-ci get pods -o json | python3 -c 'import json,sys; pods=json.load(sys.stdin)["items"]; assert len(pods)==3; assert all(p["status"]["phase"]=="Running" and all(c["ready"] and c["restartCount"]==0 for c in p["status"]["containerStatuses"]) for p in pods); print("All 3 Pods Running, ready, zero restarts")'

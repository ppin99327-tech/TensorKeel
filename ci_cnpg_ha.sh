#!/usr/bin/env bash
# Acceptance only on the uniquely named disposable Kind cluster; never production.
set -euo pipefail
umask 077
reuse="${GF_CNPG_REUSE_SECONDS:-0}"
round="${GF_CNPG_ROUND_ID:-1}"
case "$reuse" in 0|30) ;; *) exit 2;; esac
case "$round" in 1|2|3) ;; *) exit 2;; esac
[[ "$(kubectl config current-context)" == "kind-gf-ha-ci" ]]
kubectl() { command kubectl --context kind-gf-ha-ci "$@"; }
[[ "$(kubectl get nodes -o name | wc -l)" -eq 3 ]]
kubectl get nodes -o wide
kubectl taint nodes gf-ha-ci-control-plane node-role.kubernetes.io/control-plane- || true
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 2 --max-time 90 https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.28/releases/cnpg-1.28.4.yaml -o "$tmp/cnpg.yaml"
echo "8f24b9163df8ff771fc398de885e6c4052f31a1289f921f9d23024eff5e8ebbe  $tmp/cnpg.yaml" | sha256sum -c
kubectl apply --server-side -f "$tmp/cnpg.yaml"
kubectl wait --for=condition=Established crd/clusters.postgresql.cnpg.io --timeout=90s
kubectl -n cnpg-system rollout status deployment/cnpg-controller-manager --timeout=180s
# Keep the operator on the control plane during the isolated worker-node failure.
kubectl -n cnpg-system patch deployment cnpg-controller-manager --type=merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"gf-ha-ci-control-plane"}}}}}'
kubectl -n cnpg-system rollout status deployment/cnpg-controller-manager --timeout=120s
kubectl create namespace gf-ha-ci
eval "$(python3 - <<'PY'
import secrets
for n in ("ADMIN_TOKEN","RESEARCH_TOKEN","INFERENCE_TOKEN","WORKER_A_TOKEN","WORKER_B_TOKEN"):
    print(f"export {n}={secrets.token_hex(32)}")
PY
)"
kubectl -n gf-ha-ci create secret generic gf-tokens \
 --from-literal="ADMIN_TOKEN=$ADMIN_TOKEN" --from-literal="RESEARCH_TOKEN=$RESEARCH_TOKEN" \
 --from-literal="INFERENCE_TOKEN=$INFERENCE_TOKEN" --from-literal="WORKER_A_TOKEN=$WORKER_A_TOKEN" --from-literal="WORKER_B_TOKEN=$WORKER_B_TOKEN"
python3 deploy/ha.py --namespace gf-ha-ci --hub-image gpu-fabric:ha-ci --worker-image gpu-fabric:ha-ci --config cluster.example.json --secret gf-tokens --pg-secret gf-pg-dsn --include-cnpg --storage-class standard --pg-reuse-seconds "$reuse" > "$tmp/stack.json"
# Start primary on a worker so an actual disposable worker-node stop cannot kill the API.
kubectl cordon gf-ha-ci-control-plane
python3 - "$tmp/stack.json" "$tmp/pg.json" "$tmp/app.json" <<'PY'
import json,sys
m=json.load(open(sys.argv[1]))
db=next(x for x in m["items"] if x["kind"]=="Cluster")
# Only the disposable CI storage size and resource sizing are overridden.
db["spec"]["storage"]["size"]="1Gi"
db["spec"]["resources"]={"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"memory":"512Mi"}}
# Retain synchronous quorum, separate-node affinity, no forced promotion.
json.dump(db,open(sys.argv[2],"w"))
others=[x for x in m["items"] if x["kind"]!="Cluster"]
for o in others:
    if o["kind"]=="Deployment" and o["metadata"]["name"]=="gf-worker-a":
        # A known surviving test worker on control-plane (test only).
        o["spec"]["template"]["spec"]["nodeSelector"]={"kubernetes.io/hostname":"gf-ha-ci-control-plane"}
json.dump({"apiVersion":"v1","kind":"List","items":others},open(sys.argv[3],"w"))
PY
kubectl apply -f "$tmp/pg.json"
# The primary's Kubernetes node exists before permitting the third instance to schedule.
pn=""
for i in $(seq 1 90); do
 p="$(kubectl -n gf-ha-ci get cluster gf-postgres -o jsonpath='{.status.currentPrimary}')"
 if [[ -n "$p" ]]; then
  pn="$(kubectl -n gf-ha-ci get pod "$p" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
  if [[ "$pn" == gf-ha-ci-worker* ]]; then echo "Initial primary $p on $pn"; break; fi
 fi
 sleep 2
done
[[ "$pn" == gf-ha-ci-worker* ]]
kubectl uncordon gf-ha-ci-control-plane
kubectl -n gf-ha-ci wait --for=condition=Ready cluster/gf-postgres --timeout=300s
# Require three ready instances, separate worker nodes, and the real primary service.
kubectl -n gf-ha-ci get pods -l cnpg.io/cluster=gf-postgres -o wide
kubectl -n gf-ha-ci get cluster gf-postgres -o json | python3 -c 'import json,sys;c=json.load(sys.stdin);assert c["status"]["readyInstances"]==3;assert c["spec"]["postgresql"]["synchronous"]["failoverQuorum"]'
p="$(kubectl -n gf-ha-ci get cluster gf-postgres -o jsonpath='{.status.currentPrimary}')"
sync="$(kubectl -n gf-ha-ci exec "$p" -- psql -U postgres -tAc 'show synchronous_standby_names')"
echo "Synchronous standby names: $sync"
[[ "$sync" == *"ANY 1"* ]]
# CNPG's generated app secret is already scoped to this disposable test DB.
# Copy only password/username connection info into the app's expected DSN key.
# DNS on test-only ClusterIP; sslmode=require for encryption, not CA verification in CI.
python3 - <<'PY'
import json,subprocess,base64,urllib.parse
n="gf-ha-ci"
s=json.loads(subprocess.check_output(["kubectl","--context","kind-gf-ha-ci","-n",n,"get","secret","gf-postgres-app","-o","json"]))
get=lambda k:base64.b64decode(s["data"][k]).decode()
dsn="postgresql://"+urllib.parse.quote(get("username"),safe="")+":"+urllib.parse.quote(get("password"),safe="")+"@gf-postgres-rw.gf-ha-ci.svc:5432/gpu_fabric?sslmode=require"
obj={"apiVersion":"v1","kind":"Secret","metadata":{"name":"gf-pg-dsn","namespace":n},"stringData":{"dsn":dsn}}
subprocess.run(["kubectl","--context","kind-gf-ha-ci","apply","-f","-"],input=json.dumps(obj).encode(),check=True)
PY
kubectl apply -f "$tmp/app.json"
kubectl -n gf-ha-ci rollout status deployment/gf-hub --timeout=180s
kubectl -n gf-ha-ci rollout status deployment/gf-worker-a --timeout=120s
kubectl -n gf-ha-ci rollout status deployment/gf-worker-b --timeout=120s
# Three Hub replicas genuinely placed on different nodes.
kubectl -n gf-ha-ci get pods -l app=gf-hub -o json | python3 -c 'import json,sys;p=json.load(sys.stdin)["items"];assert len(p)==3;assert len({x["spec"]["nodeName"] for x in p})==3;print("3 Hub pods on 3 distinct Kind nodes")'
python3 ci_cnpg_failover.py --confirm-disposable-kind --reuse-seconds "$reuse" --round-id "$round" --output "${RUNNER_TEMP:-$tmp}/gf-cnpg-result-round-$round.json"

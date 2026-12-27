#!/usr/bin/env bash
# Disposable CI cluster only; Calico official manifest and exact image indexes.
set -euo pipefail
umask 077
work="${RUNNER_TEMP:?}/gf-network"
mkdir -p "$work"
trap 'kind delete cluster --name gf-net-ci >/dev/null 2>&1 || true; docker image rm gpu-fabric:net-ci >/dev/null 2>&1 || true; rm -rf "$work"' EXIT
kind create cluster --name gf-net-ci --config ci_kind_network.yaml --image kindest/node:v1.34.3@sha256:08497ee19eace7b4b5348db5c6a1591d7752b164530a36f855cb0f2bdcbadd48
[[ "$(kubectl config current-context)" == "kind-gf-net-ci" ]]
curl -fsSL --retry 2 --max-time 90 https://raw.githubusercontent.com/projectcalico/calico/v3.32.4/manifests/calico.yaml -o "$work/calico.yaml"
echo "9c85665dd77049c4dcb43f02a71d3b96e6fbf4b2e1a24fe7d9ff81ac491b076b  $work/calico.yaml" | sha256sum -c
python3 - "$work/calico.yaml" <<'PY'
from pathlib import Path
import sys
p=Path(sys.argv[1]);s=p.read_text()
pins={"cni":"a7fb275dccb6638c6dc7c16466c808a2839434f29f7e86f999a5a715e6da4809","node":"3487797085dbb163652640249d5e9e8d1fe85f3d87e53e839586741684a21da0","kube-controllers":"6f95752c620858ae76c48f0a078788b7481fe3ab5a8be5140836621beb9d8b06"}
for k,d in pins.items():
    x=f"quay.io/calico/{k}:v3.32.4"
    assert x in s
    s=s.replace(x,x+"@sha256:"+d)
p.write_text(s)
PY
kubectl apply --server-side -f "$work/calico.yaml"
docker build --platform linux/amd64 -f Dockerfile.pg-only --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 -t gpu-fabric:net-ci .
kind load docker-image gpu-fabric:net-ci --name gf-net-ci
kubectl -n kube-system rollout status daemonset/calico-node --timeout=240s
kubectl -n kube-system rollout status deployment/calico-kube-controllers --timeout=180s
kubectl wait --for=condition=Ready nodes --all --timeout=180s
kubectl -n kube-system rollout status deployment/coredns --timeout=120s
# Explicitly allow the dedicated disposable control-plane to host the Hub;
# probes and CPU workers are pinned to the separate worker node.
kubectl --context kind-gf-net-ci taint nodes gf-net-ci-control-plane node-role.kubernetes.io/control-plane-
if ! python3 network_policy_lab.py --confirm-disposable-kind; then
  kubectl get pods -A -o wide || true
  kubectl get events -A --sort-by=.lastTimestamp | tail -35 || true
  # Runtime logs contain no request bodies or credentials.
  kubectl -n gf-net logs deployment/gf-hub --tail=40 || true
  exit 1
fi

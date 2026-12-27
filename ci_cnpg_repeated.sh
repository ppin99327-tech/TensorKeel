#!/usr/bin/env bash
# Three independent Kind/CNPG logical fault rounds. Disposable local/CI only.
set -euo pipefail
umask 077
[[ "${GF_CONFIRM_DISPOSABLE_CNPG_ROUNDS:-0}" == 1 ]]
[[ -n "${RUNNER_TEMP:-}" && -d "$RUNNER_TEMP" ]]
[[ ! "$(kind get clusters)" =~ (^|[[:space:]])gf-ha-ci($|[[:space:]]) ]]
docker image inspect gpu-fabric:ha-ci >/dev/null
active=0
owned() {
  [[ "$active" == 1 ]] || return 1
  [[ "$(kind get nodes --name gf-ha-ci | sort)" == $'gf-ha-ci-control-plane\ngf-ha-ci-worker\ngf-ha-ci-worker2' ]]
  for n in gf-ha-ci-control-plane gf-ha-ci-worker gf-ha-ci-worker2; do
    [[ "$(docker inspect --format '{{ index .Config.Labels "io.x-k8s.kind.cluster" }}' "$n")" == gf-ha-ci ]] || return 1
  done
}
cleanup() {
  if owned; then timeout 60s kind delete cluster --name gf-ha-ci; active=0; fi
}
trap cleanup EXIT
failed=0
for round in 1 2 3; do
  [[ ! "$(kind get clusters)" =~ (^|[[:space:]])gf-ha-ci($|[[:space:]]) ]]
  rm -f "$RUNNER_TEMP/gf-cnpg-result-round-$round.json"
  active=1
  kind create cluster --name gf-ha-ci --config ci_kind_ha.yaml --image kindest/node:v1.34.3@sha256:08497ee19eace7b4b5348db5c6a1591d7752b164530a36f855cb0f2bdcbadd48 --wait 180s
  owned
  kind load docker-image gpu-fabric:ha-ci --name gf-ha-ci
  reuse=30; [[ "$round" == 1 ]] && reuse=0
  if ! GF_CNPG_ROUND_ID="$round" GF_CNPG_REUSE_SECONDS="$reuse" bash ci_cnpg_ha.sh; then failed=1; fi
  cleanup
done
[[ "$failed" == 0 ]]
python3 - "$RUNNER_TEMP" <<'PY'
import json,sys
from pathlib import Path
d=Path(sys.argv[1]);rows=[json.loads((d/f"gf-cnpg-result-round-{i}.json").read_text()) for i in range(1,4)]
assert [r["round_id"] for r in rows]==["1","2","3"]
assert [r["pg_reuse_seconds"] for r in rows]==[0,30,30]
assert all(r["passed"] is True and r["acknowledged_pre_failure_jobs_preserved"]==3 and r["degraded_new_jobs"]==1 and r["replacement_hub_persisted_jobs"]==4 and r["degraded_elapsed_s"]<=r["rto_threshold_seconds"] for r in rows)
print(json.dumps({"scope":"three independent logical Kind/CNPG node-loss rounds; single VM per run, no real GPU/physical independence","rounds":rows,"passed":True},indent=2))
PY

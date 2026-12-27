#!/usr/bin/env bash
# Explicit one-time private disposable Linux/amd64 CPU runner only.
# Downloads pinned public dependencies; no model data, GPU, cloud or registry push.
set -euo pipefail
umask 077
[[ "${GF_CONFIRM_CUDA_OCI_BUILD:-0}" == 1 ]] || { echo "Explicit disposable CPU build approval required" >&2; exit 2; }
[[ "$(uname -m)" == x86_64 && "$(uname -s)" == Linux ]]
python3 -c 'import sys; assert sys.version_info[:2]==(3,12)'
[[ -S /var/run/docker.sock ]] || { echo "Local Docker Unix socket required" >&2; exit 2; }
unset DOCKER_HOST DOCKER_CONTEXT BUILDX_BUILDER
work="$(mktemp -d "${RUNNER_TEMP:?}/gf-cuda-image.XXXXXX")"
# The candidate may be retained as local evidence on the disposable runner;
# only remove ephemeral wheels after verified context preparation.
base="$(python3 -c 'from gpu_image_delivery import CUDA_NOBLE_BASE; print(CUDA_NOBLE_BASE)')"
ca_base="$(python3 -c 'from gpu_image_delivery import CUDA_CA_BOOTSTRAP; print(CUDA_CA_BOOTSTRAP)')"
dockerroot="$(docker --host unix:///var/run/docker.sock info --format '{{.DockerRootDir}}')"
# Standard GitHub runners often start below this limit. Do NOT attempt a
# multi-GiB download or a build when either filesystem lacks reviewed space.
python3 - "$work" "$dockerroot" <<'PY'
import os,shutil,subprocess,sys
for path in sys.argv[1:]:
    try:free=shutil.disk_usage(path).free
    except PermissionError:
        # Read-only df of Docker's protected root on confirmed hosted disposable runners only.
        if os.environ.get("GITHUB_ACTIONS")!="true" or os.environ.get("RUNNER_ENVIRONMENT")!="github-hosted":raise
        raw=subprocess.check_output(['sudo','-n','df','-PB1',path],text=True,timeout=10).splitlines()[-1].split()
        free=int(raw[3])
    print("CUDA_OCI_FREE_BYTES",path,free)
    if free<35*1024**3:raise SystemExit("insufficient disk for reviewed CUDA build (35 GiB minimum)")
PY
python3 -c 'from gpu_image_delivery import cuda_pins; print("CUDA_LOCK_VERIFIED",len(cuda_pins()))'
python3 - "$work/cuda-build.lock" <<'PY'
import sys
from pathlib import Path
from gpu_image_delivery import norm
h=Path("docs/evidence/a100-torch-cu126.lock").read_text().splitlines()
# Use security overlay instead of historical vulnerable setuptools wheel;
# do not edit original historical record.
old=[x for x in h if norm(x.split(" @ ",1)[0])!="setuptools"]
overlay=[]
for p in ("requirements-gpu-worker-security.lock","requirements-gpu-worker-extra.lock"):
    overlay.extend(x for x in Path(p).read_text().splitlines() if x and not x.startswith("#"))
Path(sys.argv[1]).write_text("\n".join(old+overlay)+"\n")
PY
mkdir "$work/wheels"
PIP_CONFIG_FILE=/dev/null PIP_DISABLE_PIP_VERSION_CHECK=1 python3 -m pip download --index-url https://pypi.org/simple --no-cache-dir --no-deps --only-binary=:all: --require-hashes -r "$work/cuda-build.lock" --dest "$work/wheels"
docker --host unix:///var/run/docker.sock pull --platform linux/amd64 "$base"
docker --host unix:///var/run/docker.sock pull --platform linux/amd64 "$ca_base"
python3 gpu_image_delivery.py prepare --profile cuda --base "$base" --wheelhouse "$work/wheels" --output "$work/context"
python3 gpu_image_delivery.py verify --context "$work/context"
rm -rf "$work/wheels"
install_tool(){
 local n=$1 v=$2 sum=$3 a
 a="${n}_${v}_linux_amd64.tar.gz"
 curl --fail --silent --show-error --location --retry 2 --max-time 120 "https://github.com/anchore/$n/releases/download/v$v/$a" -o "$work/$a"
 (cd "$work"; printf '%s  %s\n' "$sum" "$a" | sha256sum -c -)
 tar -xzf "$work/$a" -C "$work" "$n"
}
install_tool syft 1.58.0 8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8
install_tool grype 0.124.0 eac3d7bfde660dcf286c32da3e470e1dd957fe5fe31bf4b32967587b35fb28fe
GRYPE_CHECK_FOR_APP_UPDATE=false GRYPE_DB_CACHE_DIR="$work/db" "$work/grype" db update
# No GPU runtime is used. The prepared local context and local Docker Unix
# socket are required by the lab; no pull, registry publish or remote scan.
cleanup=()
if [[ "${GITHUB_ACTIONS:-}" == true && "${RUNNER_ENVIRONMENT:-}" == github-hosted ]]; then cleanup+=(--confirm-disposable-hosted-cleanup); fi
set +e
python3 gpu_image_lab.py --context "$work/context" --tag gpu-fabric-local:cuda-cpu-scan --evidence "$work/evidence" --db "$work/db" --syft-archive "$work/syft_1.58.0_linux_amd64.tar.gz" --grype-archive "$work/grype_0.124.0_linux_amd64.tar.gz" --confirm-disposable-local-runner --confirm-signed-ubuntu-bootstrap "${cleanup[@]}"
code=$?
set -e
if [[ -f "$work/evidence/summary.json" ]]; then
 cat "$work/evidence/summary.json"
 # Optional private authorized job log evidence only (bounded raw chunks).
 if [[ "${GF_EMIT_PRIVATE_SCAN_LOG:-0}" == 1 ]]; then
    python3 - "$work/evidence" <<'PY'
import sys
from pathlib import Path
from ci_image_audit import emit_raw
p=Path(sys.argv[1])
for name in ("syft","cdx","grype"):
    emit_raw("cuda-worker",name,(p/("image."+name+".json")).read_bytes())
PY
 fi
fi
if [[ -n "${GF_RELEASE_EVIDENCE_DIR:-}" && -d "$work/evidence" ]]; then
 if ! python3 ci_preserve_scan.py "$work/evidence" "$GF_RELEASE_EVIDENCE_DIR" "$RUNNER_TEMP" "cuda-worker"; then
   [[ "$code" != 0 ]] || code=1
 fi
fi
exit "$code"

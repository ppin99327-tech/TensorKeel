#!/usr/bin/env bash
# Local scans in a disposable Linux/amd64 runner; no image or SBOM is submitted to scanners.
set -euo pipefail
umask 077
work="${RUNNER_TEMP:?use a dedicated CI runner}/gf-supply-chain"
mkdir -p "$work"
cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "${GF_RELEASE_EVIDENCE_DIR:-}" ]]; then
    if ! python3 ci_preserve_scan.py "$work" "$GF_RELEASE_EVIDENCE_DIR" "$RUNNER_TEMP" "cpu-audit"; then
      echo "Requested private scan evidence could not be retained" >&2
      [[ "$status" != 0 ]] || status=1
    fi
  fi
  docker image rm gpu-fabric:audit-pool gpu-fabric:audit-ha gpu-fabric:audit-s3 gpu-fabric:audit-alpine-ha gpu-fabric:audit-alpine-s3 >/dev/null 2>&1 || true; rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
if [[ -n "${GF_RELEASE_EVIDENCE_DIR:-}" ]]; then export GF_IMAGE_AUDIT_LOG_RAW=0; fi
install_tool() {
  local name=$1 version=$2 checksum=$3
  local archive="${name}_${version}_linux_amd64.tar.gz"
  curl --fail --silent --show-error --location --retry 2 --max-time 120 "https://github.com/anchore/$name/releases/download/v$version/$archive" -o "$work/$archive"
  (cd "$work"; printf '%s  %s\n' "$checksum" "$archive" | sha256sum -c -)
  tar -xzf "$work/$archive" -C "$work" "$name"
}
install_tool syft 1.58.0 8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8
install_tool grype 0.124.0 eac3d7bfde660dcf286c32da3e470e1dd957fe5fe31bf4b32967587b35fb28fe
export PATH="$work:$PATH" SYFT_CHECK_FOR_APP_UPDATE=false GRYPE_CHECK_FOR_APP_UPDATE=false GRYPE_DB_CACHE_DIR="$work/db"
syft version
grype version
grype db update
grype db status -o json > "$work/db.json"
export GRYPE_DB_AUTO_UPDATE=false GRYPE_DB_VALIDATE_BY_HASH_ON_START=true GRYPE_DB_VALIDATE_AGE=true GRYPE_DB_MAX_ALLOWED_BUILT_AGE=72h
printf '{}\n' > "$work/syft.yaml"
printf 'ignore: []\nonly-fixed: false\n' > "$work/grype.yaml"
read -r -a variants <<< "${GF_IMAGE_AUDIT_VARIANTS:-ha s3 alpine-ha alpine-s3}"
[[ ${#variants[@]} -ge 1 && ${#variants[@]} -le 5 ]]
declare -A seen
for variant in "${variants[@]}"; do
  case "$variant" in pool|ha|s3|alpine-ha|alpine-s3) ;; *) echo "unsupported image variant" >&2; exit 1;; esac
  [[ ! ${seen[$variant]+x} ]] || { echo "duplicate image variant" >&2; exit 1; }
  seen[$variant]=1
done
for variant in "${variants[@]}"; do
  s3=0; [[ "$variant" == *s3 ]] && s3=1
  base=python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76
  if [[ "$variant" == alpine-* ]]; then base=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10; fi
  image="gpu-fabric:audit-$variant"
  [[ "$base" =~ @sha256:[a-f0-9]{64}$ ]]
  docker pull --platform linux/amd64 "$base"
  docker image inspect "$base" --format 'BASE_IMAGE {{.Os}}/{{.Architecture}} {{json .RepoDigests}}'
  if [[ "$variant" == pool ]]; then
    docker build --pull=false --platform linux/amd64 -f Dockerfile.pool --build-arg BASE_IMAGE="$base" -t "$image" .
  else
    docker build --pull=false --platform linux/amd64 -f Dockerfile.ha --build-arg BASE_IMAGE="$base" --build-arg WITH_S3="$s3" -t "$image" .
  fi
  imageid="$(docker image inspect "$image" --format '{{.Id}}')"
  docker image inspect "$imageid" --format 'AUDIT_IMAGE {{.Os}}/{{.Architecture}} {{.Config.User}} {{json .Config.Entrypoint}}'
  bash ci_image_notices.sh "$imageid"
  docker run --pull=never --rm --network none --entrypoint python3 "$imageid" -m pip check
  if [[ "$variant" == pool ]]; then
    docker run --pull=never --rm --network none --entrypoint python3 "$imageid" -c 'import gateway,hub,worker,ssl,sqlite3; print("AUDIT_CPU_POOL",ssl.OPENSSL_VERSION,sqlite3.sqlite_version)'
  else
    docker run --pull=never --rm --network none --entrypoint python3 "$imageid" -c 'import psycopg,ssl,sqlite3,shutil; print("AUDIT_RUNTIME", psycopg.__version__, psycopg.pq.__impl__, psycopg.pq.version(), ssl.OPENSSL_VERSION, sqlite3.sqlite_version, "openssl_cli", bool(shutil.which("openssl")))'
  fi
  if [[ "$s3" == 1 ]]; then docker run --pull=never --rm --network none --entrypoint python3 "$image" -c 'import boto3; print("AUDIT_S3_IMPORT",boto3.__version__)'; fi
  docker run --pull=never --rm --network none --entrypoint python3 -v "$PWD/quickstart.py:/app/quickstart.py:ro" -v "$PWD/cluster.example.json:/app/cluster.example.json:ro" "$image" /app/quickstart.py
  docker run --pull=never --rm --network none --entrypoint python3 "$image" -m pip list --format=json > "$work/$variant-pip.json"
  syft -c "$work/syft.yaml" "docker:$imageid" -o "cyclonedx-json=$work/$variant.cdx.json" -o "syft-json=$work/$variant.syft.json"
  grype -c "$work/grype.yaml" "sbom:$work/$variant.syft.json" -o json > "$work/$variant.grype.json"
  python3 ci_image_audit.py "$work" "$variant" "$imageid" --require-source-binding
done
# Both variants are scanned and evidence emitted before the strict gate can fail.
if [[ "${GF_IMAGE_AUDIT_STRICT:-0}" == 1 ]]; then
  python3 - "$work" "${variants[@]}" <<'PYGATE'
import json, sys
from pathlib import Path
p=Path(sys.argv[1])
blocked=[v for v in sys.argv[2:] if json.loads((p/f"{v}.gate.json").read_text())["blocked"]]
if blocked:
    raise SystemExit("Known High/Critical/Unknown vulnerability prevents release: "+", ".join(blocked))
PYGATE
fi

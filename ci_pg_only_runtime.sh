#!/usr/bin/env bash
# Run only on a disposable bounded private standard CPU runner.
set -euo pipefail
umask 077
work="${RUNNER_TEMP:?}/gf-pg-only"
mkdir -p "$work"
cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "${GF_RELEASE_EVIDENCE_DIR:-}" ]]; then
    if ! python3 ci_preserve_scan.py "$work" "$GF_RELEASE_EVIDENCE_DIR" "$RUNNER_TEMP" "pg-only"; then
      echo "Requested private scan evidence could not be retained" >&2
      [[ "$status" != 0 ]] || status=1
    fi
  fi
  docker rm -fv gf-pgonly17 gf-pgonly18 >/dev/null 2>&1 || true; docker network rm gf-pg-only >/dev/null 2>&1 || true; docker image rm gpu-fabric:pgonly-ha gpu-fabric:pgonly-s3 >/dev/null 2>&1 || true; rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT
if [[ -n "${GF_RELEASE_EVIDENCE_DIR:-}" ]]; then export GF_IMAGE_AUDIT_LOG_RAW=0; fi
install_tool(){
 local name=$1 version=$2 checksum=$3 archive
 archive="${name}_${version}_linux_amd64.tar.gz"
 curl --fail --silent --show-error --location --retry 2 --max-time 120 "https://github.com/anchore/$name/releases/download/v$version/$archive" -o "$work/$archive"
 (cd "$work"; printf '%s  %s\n' "$checksum" "$archive" | sha256sum -c -)
 tar -xzf "$work/$archive" -C "$work" "$name"
}
install_tool syft 1.58.0 8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8
install_tool grype 0.124.0 eac3d7bfde660dcf286c32da3e470e1dd957fe5fe31bf4b32967587b35fb28fe
export PATH="$work:$PATH" SYFT_CHECK_FOR_APP_UPDATE=false GRYPE_CHECK_FOR_APP_UPDATE=false GRYPE_DB_CACHE_DIR="$work/db"
syft version; grype version; grype db update; grype db status -o json > "$work/db.json"
export GRYPE_DB_AUTO_UPDATE=false GRYPE_DB_VALIDATE_BY_HASH_ON_START=true GRYPE_DB_VALIDATE_AGE=true GRYPE_DB_MAX_ALLOWED_BUILT_AGE=72h
printf '{}\n' > "$work/syft.yaml"
printf 'ignore: []\nonly-fixed: false\n' > "$work/grype.yaml"
for variant in pgonly-ha pgonly-s3; do
 s3=0; [[ "$variant" == *s3 ]] && s3=1
 image="gpu-fabric:$variant"
 docker build --platform linux/amd64 -f Dockerfile.pg-only --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 --build-arg WITH_S3="$s3" -t "$image" .
 imageid="$(docker image inspect "$image" --format '{{.Id}}')"
 bash ci_image_notices.sh "$imageid"
 docker save "$image" -o "$work/$variant.tar"
 echo "PGONLY_LAYER_VARIANT $variant"
 python3 pg_only_layers.py "$work/$variant.tar"
 rm "$work/$variant.tar"
 docker run --pull=never --rm --network none --entrypoint sh "$image" -c 'set -eu; ! apk info -e sqlite-libs; python3 -c "import importlib.util,hub,gateway,worker,psycopg; assert importlib.util.find_spec(\"sqlite3\") is None and importlib.util.find_spec(\"_sqlite3\") is None; print(\"PGONLY_RUNTIME_NO_SQLITE\",psycopg.__version__)"; openssl version; apk info -v | sort'
 docker run --pull=never --rm --network none --entrypoint python3 "$image" -m pip check
 docker run --pull=never --rm --network none --entrypoint python3 "$image" -m pip list --format=json > "$work/$variant-pip.json"
 if [[ "$s3" == 1 ]]; then docker run --pull=never --rm --network none --entrypoint python3 "$image" -c 'import boto3;print("PGONLY_S3_IMPORT",boto3.__version__)'; fi
 syft -c "$work/syft.yaml" "docker:$imageid" -o "cyclonedx-json=$work/$variant.cdx.json" -o "syft-json=$work/$variant.syft.json"
 grype -c "$work/grype.yaml" "sbom:$work/$variant.syft.json" -o json > "$work/$variant.grype.json"
 python3 - "$work/$variant.syft.json" <<'PY'
import json,sys
artifacts=json.load(open(sys.argv[1]))["artifacts"]
assert not [x for x in artifacts if x["name"].lower() in {"sqlite","sqlite3","sqlite-libs","libsqlite3"}]
print("PGONLY_SQLITE_ARTIFACT_ABSENT")
PY
 python3 ci_image_audit.py "$work" "$variant" "$imageid" --require-source-binding
done
docker network create --internal gf-pg-only >/dev/null
for pgver in 17 18; do
 if [[ "$pgver" == 17 ]]; then db=postgres:17.12@sha256:6114b760ee2297b648beb51c25a7beb32c5096e4a7c20d9f74191a58f6206934; else db=postgres:18.4@sha256:4cc13dede823cab4e05290c7fb3350fb4e599ecabd9b07e6706b5d5e8f5bc929; fi
 name="gf-pgonly$pgver"; export POSTGRES_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
 echo "::add-mask::$POSTGRES_PASSWORD"
 docker run -d --name "$name" --network gf-pg-only --env POSTGRES_PASSWORD --env POSTGRES_USER=gfci --env POSTGRES_DB=gfci "$db" >/dev/null
 for n in {1..50}; do
   if docker exec "$name" pg_isready -U gfci -d gfci -h 127.0.0.1 >/dev/null 2>&1; then break; fi
   sleep 1
 done
 docker exec "$name" pg_isready -U gfci -d gfci -h 127.0.0.1 >/dev/null
 docker exec "$name" postgres --version
 export GPU_FABRIC_TEST_PG_DSN="postgresql://gfci:$POSTGRES_PASSWORD@$name/gfci"
 echo "::add-mask::$GPU_FABRIC_TEST_PG_DSN"
 for variant in pgonly-ha pgonly-s3; do
   echo "PGONLY_REAL_PG $pgver $variant"
   docker run --rm --network gf-pg-only --env GPU_FABRIC_TEST_PG_DSN --entrypoint python3 -v "$PWD/pg_only_runtime_lab.py:/app/pg_only_runtime_lab.py:ro" -v "$PWD/cluster.example.json:/app/cluster.example.json:ro" "gpu-fabric:$variant" /app/pg_only_runtime_lab.py --confirm-disposable-pg --require-absent-sqlite
 done
 docker run --rm --network gf-pg-only --env GPU_FABRIC_TEST_PG_DSN --entrypoint python3 -v "$PWD/tests:/app/tests:ro" -v "$PWD/deploy:/app/deploy:ro" -v "$PWD/cluster.example.json:/app/cluster.example.json:ro" gpu-fabric:pgonly-s3 -m unittest discover -s /app/tests -p test_pg_only.py -v
 docker run --rm --network gf-pg-only --env GPU_FABRIC_TEST_PG_DSN --entrypoint sh -v "$PWD/tests:/app/tests:ro" -v "$PWD/deploy:/app/deploy:ro" -v "$PWD/cluster.example.json:/app/cluster.example.json:ro" gpu-fabric:pgonly-s3 -c 'PYTHONPATH=/app:/app/tests python3 -m unittest -v test_ha.TestPG test_pg_real_extended.RealPGExtended test_worker_rollout.RealPGGuard'
 docker rm -fv "$name" >/dev/null
 unset POSTGRES_PASSWORD GPU_FABRIC_TEST_PG_DSN
done

# A report-only compatibility run can still succeed while the release gate
# remains blocked. Strict acceptance requires both variants to be clean.
if [[ "${GF_IMAGE_AUDIT_STRICT:-0}" == 1 ]]; then
 python3 - "$work" <<'PYGATE'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
blocked=[v for v in ("pgonly-ha","pgonly-s3") if json.loads((p/f"{v}.gate.json").read_text())["blocked"]]
if blocked:raise SystemExit("Known High/Critical/Unknown vulnerability prevents release: "+", ".join(blocked))
PYGATE
fi

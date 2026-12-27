#!/usr/bin/env bash
# Only for disposable runners; exact test names, non-production credentials and network.
set -euo pipefail
umask 077
work="${RUNNER_TEMP:?}/gf-alpine-security"
mkdir -p "$work"
trap 'docker rm -fv gf-alpine-pg17 gf-alpine-pg18 >/dev/null 2>&1 || true; docker network rm gf-alpine-security >/dev/null 2>&1 || true; docker image rm gpu-fabric:alpine-patched-ha gpu-fabric:alpine-patched-s3 >/dev/null 2>&1 || true; rm -rf "$work"' EXIT
install_tool() {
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
export GRYPE_DB_AUTO_UPDATE=false
for variant in alpine-patched-ha alpine-patched-s3; do
 s3=0; [[ "$variant" == *s3 ]] && s3=1
 image="gpu-fabric:$variant"
 docker build --platform linux/amd64 -f Dockerfile.ha --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 --build-arg WITH_S3="$s3" -t "$image" .
 imageid="$(docker image inspect "$image" --format '{{.Id}}')"
 docker run --rm --network none --entrypoint python3 "$image" -m pip check
 docker run --rm --network none --entrypoint sh "$image" -c 'openssl version && apk info -v | sort' | sed 's/^/AUDIT_APK /'
 docker run --rm --network none --entrypoint python3 "$image" -c 'import psycopg,ssl,sqlite3,shutil; assert shutil.which("openssl"); print("AUDIT_RUNTIME", psycopg.__version__, psycopg.pq.__impl__, psycopg.pq.version(), ssl.OPENSSL_VERSION, sqlite3.sqlite_version)'
 if [[ "$s3" == 1 ]]; then docker run --rm --network none --entrypoint python3 "$image" -c 'import boto3; print("AUDIT_S3_IMPORT",boto3.__version__)'; fi
 docker run --rm --network none --entrypoint python3 -v "$PWD/quickstart.py:/app/quickstart.py:ro" -v "$PWD/cluster.example.json:/app/cluster.example.json:ro" "$image" /app/quickstart.py
 docker run --rm --network none --entrypoint python3 "$image" -m pip list --format=json > "$work/$variant-pip.json"
 syft "docker:$image" -o "cyclonedx-json=$work/$variant.cdx.json" -o "syft-json=$work/$variant.syft.json"
 grype "sbom:$work/$variant.syft.json" -o json > "$work/$variant.grype.json"
 python3 ci_image_audit.py "$work" "$variant" "$imageid"
done
docker network create --internal gf-alpine-security >/dev/null
for pgver in 17 18; do
 if [[ "$pgver" == 17 ]]; then db=postgres:17.12@sha256:6114b760ee2297b648beb51c25a7beb32c5096e4a7c20d9f74191a58f6206934; else db=postgres:18.4@sha256:4cc13dede823cab4e05290c7fb3350fb4e599ecabd9b07e6706b5d5e8f5bc929; fi
 name="gf-alpine-pg$pgver"
 export POSTGRES_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
 echo "::add-mask::$POSTGRES_PASSWORD"
 docker run -d --name "$name" --network gf-alpine-security --env POSTGRES_PASSWORD --env POSTGRES_USER=gfci --env POSTGRES_DB=gfci "$db" >/dev/null
 for n in {1..50}; do
   if docker exec "$name" pg_isready -U gfci -d gfci -h 127.0.0.1 >/dev/null 2>&1; then break; fi
   sleep 1
 done
 docker exec "$name" pg_isready -U gfci -d gfci -h 127.0.0.1 >/dev/null
 docker exec "$name" postgres --version
 export GPU_FABRIC_TEST_PG_DSN="postgresql://gfci:$POSTGRES_PASSWORD@$name/gfci"
 echo "::add-mask::$GPU_FABRIC_TEST_PG_DSN"
 docker run --rm --network gf-alpine-security --env GPU_FABRIC_TEST_PG_DSN --entrypoint python3 -v "$PWD/tests:/app/tests:ro" -v "$PWD/deploy:/app/deploy:ro" -v "$PWD/cluster.example.json:/app/cluster.example.json:ro" -v "$PWD/ci_alpine_pg.py:/app/ci_alpine_pg.py:ro" gpu-fabric:alpine-patched-s3 /app/ci_alpine_pg.py
 docker rm -fv "$name" >/dev/null
 unset POSTGRES_PASSWORD GPU_FABRIC_TEST_PG_DSN
done

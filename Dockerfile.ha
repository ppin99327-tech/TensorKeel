# Build with a trusted immutable Python container image.
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
ARG BASE_IMAGE
RUN --network=none python3 -c 'import re,sys; assert re.fullmatch(r".+@sha256:[0-9a-f]{64}",sys.argv[1]), "immutable base image digest required"' "${BASE_IMAGE}"
WORKDIR /app
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md /app/
COPY requirements-ha.txt requirements-s3.txt requirements-ha-linux-amd64-py312.lock requirements-ha-s3-linux-amd64-py312.lock requirements-pip.lock requirements-ha-linux-amd64-musl-py312.lock requirements-ha-s3-linux-amd64-musl-py312.lock alpine-v325-security-packages.lock /app/
ARG WITH_S3=0
# Default: audited CPython 3.12 Linux/amd64 wheels. Other platforms require a new lock/scan.
ARG DEPENDENCY_MODE=locked
RUN set -eu; \
    case "$WITH_S3" in 0|1) ;; *) echo "WITH_S3 must be 0 or 1" >&2; exit 1;; esac; \
    if [ "$DEPENDENCY_MODE" = "locked" ]; then \
      python3 -c 'import platform,sys; assert sys.version_info[:2]==(3,12) and platform.system()=="Linux" and platform.machine()=="x86_64" and platform.python_implementation()=="CPython", "audited lock requires Linux amd64 CPython 3.12"'; \
      lock=requirements-ha-linux-amd64-py312.lock; \
      if [ -f /etc/alpine-release ]; then \
        case "$(cat /etc/alpine-release)" in 3.25.*) ;; *) echo "Alpine locked image requires verified v3.25 branch" >&2; exit 1;; esac; \
        apk add --no-cache --upgrade $(grep -v '^#' alpine-v325-security-packages.lock); \
        openssl version; \
        lock=requirements-ha-linux-amd64-musl-py312.lock; \
        if [ "$WITH_S3" = "1" ]; then lock=requirements-ha-s3-linux-amd64-musl-py312.lock; fi; \
      elif [ "$WITH_S3" = "1" ]; then lock=requirements-ha-s3-linux-amd64-py312.lock; fi; \
      python3 -m pip install --no-cache-dir --only-binary=:all: --require-hashes -r requirements-pip.lock; \
      python3 -m pip install --no-cache-dir --only-binary=:all: --require-hashes -r "$lock"; \
    elif [ "$DEPENDENCY_MODE" = "unlocked-development" ]; then \
      pip install --no-cache-dir -r requirements-ha.txt; \
      if [ "$WITH_S3" = "1" ]; then pip install --no-cache-dir -r requirements-s3.txt; fi; \
    else echo "invalid DEPENDENCY_MODE" >&2; exit 1; fi; \
    pip check
COPY ingress.py credentials.py api_contract.py sqlite_security.py broker.py inference.py telemetry.py kv.py perf.py faults.py compliance.py release_gate.py storage.py hub.py pgstore.py enterprise_identity.py gateway.py ops_capacity.py enterprise_ops.py resource_accounting.py worker.py software_slices.py slice_executor.py vllm_slice_executor.py supervise_vllm.py model_manifest.py model_install.py model_admin.py rdma_fabric.py fabric_admin.py model_distribution.py serving_engines.py serving_protocol.py serving_plane.py kv_affinity.py serving_admin.py serving_lifecycle.py serving_autoscale.py serving_gate.py serving_controller.py serving_runtime.py serving_launch.py serving_status.py node_admin.py node_enrollment.py node_admission.py gpu_acceptance.py dashboard.html /app/
COPY deploy/collect_node.py /app/deploy/collect_node.py
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 1000
ENTRYPOINT ["python3","/app/gateway.py"]

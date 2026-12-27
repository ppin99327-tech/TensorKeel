# Supply a vetted Python/PyTorch-CUDA application base image with the desired dependencies.
# For vLLM gateway use a CPU Python base containing local transformers/tokenizers.
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
ARG BASE_IMAGE
RUN --network=none python3 -c 'import re,sys; assert re.fullmatch(r".+@sha256:[0-9a-f]{64}",sys.argv[1]), "immutable base image digest required"' "${BASE_IMAGE}"
WORKDIR /app
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md /app/
COPY sqlite_security.py broker.py server.py inference.py kv.py /app/
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 1000
ENTRYPOINT ["python3","/app/server.py"]

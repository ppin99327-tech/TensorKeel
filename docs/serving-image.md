# Dedicated NVIDIA serving images (P0)

This is an operator-managed, single whole-GPU engine container overlay.
It is not a virtual GPU, arbitrary CUDA container sharing, multi-GPU tensor
parallelism or direct cross-model KV tensor sharing. No HAMi, MIG, MPS,
driver hooks or transparent CUDA interception are used.

## Support and compatibility gates

| Engine | Immutable reviewed upstream base repository (example) | Required runtime | Model format | Real image/GPU evidence |
| --- | --- | --- | --- | --- |
| vLLM | `vllm/vllm-openai@sha256:…` | Python, exact vLLM/Torch/Transformers, reviewed CUDA and driver, explicit CC list | local reviewed Safetensors and tokenizer | NOT TESTED |
| SGLang | `lmsysorg/sglang@sha256:…` | Python, exact SGLang/Torch/Transformers, reviewed CUDA and driver, explicit CC list | local reviewed Safetensors and tokenizer | NOT TESTED |
| llama.cpp | `ghcr.io/ggml-org/llama.cpp@sha256:…` | Python support in approved derived base, exact llama-server binary SHA256, CUDA runtime, explicit CC list | reviewed GGUF (manual artifact preparation) | NOT TESTED |

The example repository names are not endorsements of any mutable tag or
image release. All reviewed base images must already be available locally and
include Python 3.10–3.14 and the required engine, libraries and tools;
a minimal upstream llama.cpp image may need a separately reviewed immutable
base with Python. This overlay does not install those dependencies.

Compatibility must be checked against the exact upstream release:

* [NVIDIA CUDA minor-version compatibility](https://docs.nvidia.com/deploy/cuda-compatibility/latest/minor-version-compatibility.html)
  and [toolkit release notes](https://docs.nvidia.com/cuda/cuda-toolkit-release-notes/index.html):
  Linux CUDA 12.x minimum family floor 525.60.13, CUDA 13.x floor 580.0.
  These are **not** certifications of particular toolkit features or kernels;
  choose the stronger driver requirement, including exact CUDA toolkit release
  notes, engine kernels and GPU architecture limits.
* [vLLM GPU installation](https://docs.vllm.ai/en/latest/getting_started/installation/gpu/)
  and [serve options](https://docs.vllm.ai/en/stable/cli/serve/):
  the current NVIDIA GPU documentation specifies compute capability 7.5+
  (older releases may have different requirements). Match the exact published
  wheel build, Torch, CUDA, engine version and supported architecture.
* [SGLang installation and quickstart](https://docs.sglang.io/docs/get-started/quickstart)
  and [server arguments](https://github.com/sgl-project/sgl-project.github.io/blob/main/markdown/advanced_features/server_arguments.md):
  select the precise CUDA build and validate the required CLI arguments.
* [llama.cpp build instructions](https://github.com/ggml-org/llama.cpp/blob/master/docs/build.md)
  and [server arguments](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md):
  verify a CUDA-enabled build for the approved GPU architecture, server
  command, binary hash and loaded CUDA runtime.

A passing family-floor check is insufficient. The launcher rejects
multiple visible GPUs, MIG, an unreviewed compute capability, mismatching
CUDA, unreviewed driver or package version, and any missing required CLI
flag. Any upstream version removing a required flag is unsupported until
reviewed and updated. The single-card historical A100 worker result is not
evidence for these dedicated engine images.

## Reviewed specification and offline build

Create a JSON file with exactly these fields; placeholder values below **are
not approved runtime values**:

```json
{
  "schema":"gf-dedicated-serving-runtime-v1",
  "engine":"vllm",
  "base_image":"vllm/vllm-openai@sha256:<reviewed-linux-amd64-digest>",
  "python":"3.12",
  "cuda":"12.8",
  "minimum_driver":"<reviewed-driver-version>",
  "compute_capabilities":["8.0"],
  "packages":{"vllm":"<exact-version>","torch":"<exact-version>","transformers":"<exact-version>"},
  "engine_binary":null,
  "engine_binary_sha256":null,
  "engine_revision":"<reviewed-release-or-source-commit>",
  "review_reference":"<internal-release-review-id>",
  "mode":"generate"
}
```

For SGLang, replace the engine and package key with `sglang`; for llama.cpp
use `llama_cpp`, empty packages, an absolute reviewed `llama-server` binary
path and its SHA256. `mode` is generate, embedding, or rerank. Models must
actually support the selected mode; a flag's existence does not verify model
output or endpoint semantics.

```sh
python serving_image.py plan --runtime-spec reviewed-runtime.json
python serving_image.py prepare --runtime-spec reviewed-runtime.json --output /tmp/gf-engine-context
python serving_image.py verify-context --context /tmp/gf-engine-context
BASE="$(python -c 'import json; print(json.load(open("reviewed-runtime.json"))["base_image"])')"
CONTEXT_SHA256="$(sha256sum /tmp/gf-engine-context/build-manifest.json | cut -d' ' -f1)"
# Separately obtain/approve/import the exact base image; verify provenance and
# licenses before build. This command itself must not pull or download weights.
docker build --network=none --pull=false --platform linux/amd64 \
  --build-arg BASE_IMAGE="$BASE" --build-arg CONTEXT_SHA256="$CONTEXT_SHA256" \
  -t gpu-fabric-serving:local /tmp/gf-engine-context
docker image inspect gpu-fabric-serving:local > image-inspect.json
```

BuildKit is required for network-disabled RUN. Use a local, restricted
builder with no registry egress; a missing base is a blocker, not permission
to fetch a mutable replacement. Context hashes cover the source and
runtime specification; build verifies package metadata only (not engine
imports or model execution). Builds run as root solely for copying/checking
the overlay; runtime UID/GID is 1000.

Use the exact Syft/Grype tool versions pinned by `gpu_image_lab.py` and a
fresh scanner DB; produce native Syft JSON, CycloneDX JSON, Grype JSON and
Grype DB status JSON against the actual local image ID (see existing image
delivery gate). Then:

```sh
python serving_image.py verify-scan --context /tmp/gf-engine-context \
  --image-inspect image-inspect.json --syft syft.json --cdx cyclonedx.json \
  --grype grype.json --db grype-db.json
```

This rejects evidence for unrelated image IDs, stale DBs, absent expected
packages, suppressed/unknown/High/Critical results. A scan pass is not a
signature, vendor license grant, FTO review, runtime readiness or GPU test.
Publish only after legal/provenance review and digest-pinned deployment
review. No GPU image or weights are bundled with this source repository.

## Artifact and launch contract

The Safetensors artifact directory is produced by the existing ModelStore
with immutable artifact ID, manifest/review hashes and readonly tree. For
llama.cpp, the operator must prepare a separately licensed manifest and
review package using the same reviewed identity rules, exactly one
`model.gguf` and reviewed license under `model/`. The existing ModelStore
does not automatically install GGUF or convert weights. The GGUF file format
header is checked before startup, but safe parser behavior and model
semantics remain runtime review requirements.

Dedicated launch arguments are intentionally fixed:

```sh
python3 /app/serving_image.py verify-artifact \
  --engine vllm --artifact-root /models/<artifact-id> \
  --manifest-sha256 <manifest-hash> --review-sha256 <review-hash> \
  --profile <model-profile> --max-context 4096 \
  --tokenizer-subpath . --kv-bytes-per-token <reviewed-integer>
# Same arguments, replacing verify-artifact with run.
```

Use Kubernetes read-only model and secret mounts, no other tenant workloads
in the engine pod, GPU limit nvidia.com/gpu=1, no privilege escalation,
read-only root filesystem, writable /tmp and engine-specific scratch
volumes as reviewed, and private NetworkPolicy permitting only approved
router and probes. The image entrypoint is
`python3 /app/serving_image.py run`. The runtime spec is baked in at
`/app/serving-runtime.json`; exact profile and resource contract come from
the reviewed orchestration plan.

The engine binds loopback port 8000; the private HTTPS frontend binds 8443.
Mount the reviewed TLS keypair at /engine-tls/tls.crt and /engine-tls/tls.key
and a sufficiently random token at /engine-token/token (not world-readable).
The keypair SAN must match the approved router endpoint; the router must
verify the expected CA. Do not expose the engine Service publicly. The
health endpoint does not reveal model content or token; model discovery,
metrics and inference require the token. Secret rotation requires a
controlled engine rollout. The actual health response verifies that the
loopback model-list endpoint reports the reviewed profile, not just TCP
connectivity. Request validation forbids arbitrary URLs, remote image
references, extra operation fields and mismatched model IDs. Streaming
is bounded and the frontend does not retry accepted inference.

Only application-level queueing/affinity is used. Fixed engine flags turn
off prefix reuse and CPU offload where exposed, avoid remote code and
select one GPU. Token/vision/model support remains the router's explicit
capability contract and actual upstream compatibility gate. No engine
logs containing user request content are exposed.

## Evidence gates (do not combine them)

1. **Context verification:** tested offline; byte/hash and malicious path,
   package/version, single-GPU telemetry contract fixtures.
2. **CPU proxy contract:** real loopback HTTPS with synthetic engine,
   authenticated health/model operations and SSE. This is not an actual
   model inference, image build or GPU result.
3. **OCI build and scan:** exact reviewed digest, local image identity,
   full SBOM and fresh scanner gate; no actual engine image was built or
   scanned in the current local lab.
4. **Dedicated real GPU acceptance:** actual engine/version, GPU UUID,
   driver/CUDA/architecture, immutable model and engine image IDs, startup,
   real model discovery/inference (including relevant embeddings/rerank),
   measured token usage and stream/cancel/failure behavior, engine health,
   runtime resource ceilings and private TLS. Record failures as failures.
5. **Kubernetes acceptance:** actual Pod, mounted secrets, image digest,
   deployment/rollback, Service/NetworkPolicy, fault and failover behavior.
   One whole-GPU success does not establish multi-node or 128-card capacity.

No actual model weights were downloaded, engine runtime installed, paid GPU
allowance used, or project source uploaded for these offline checks.

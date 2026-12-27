# Private CPU-only engine OCI evaluation matrix (0.43)

**Security remediation:** the full-cuda llama.cpp lane is blocked by observed package vulnerabilities. The proposed release lane now uses [a separately audited server-only repair](llama-security-remediation.md). The legacy matrix below preserves the exact prior evaluation; it is not a release approval.

This matrix is an engineering evaluation, **not** approved production
runtime, GPU execution, source publication, container redistribution or
commercial/legal clearance. It downloads no weights or model files, starts
no inference engine and calls no GPU. Actual OCI build and scan evidence
are accepted only after a real local Docker run on a disposable CPU runner.

## Exact public bases and practical disk budget

The public Docker Hub / GHCR tag and linux/amd64 digest metadata were queried
2026-12-27. The SHA below is the **platform manifest**, not merely a tag or
local image configuration ID. The build accepts only this manifest and
validates the local image's RepoDigests and platform; for entries where the
registry config blob was also verified by SHA, that exact config ID must
match. No image layers were pulled for this metadata review. Exact package
versions are extracted from the pinned image using the CPU-only metadata
probe; do not infer an installed Torch/Transformers version from the tag.

| Engine | Public release/tag | linux/amd64 manifest SHA256 | compressed bytes | minimum free bytes |
|---|---|---|---:|---:|
| vLLM | vllm/vllm-openai:v0.36.0 | c2e25b009b8319d13555ef770547208444d6d5d8ab6eed6ef407871863a32ec1 | 10,151,030,484 | 49,194,056,528 |
| SGLang | lmsysorg/sglang-runtime:v1.0.1 | a16ff533a5371d52e283766f4aac59e6b63c745fb61faec87f8ea0a0c3821c90 | 15,712,444,773 | 71,439,713,684 |
| llama.cpp | ghcr.io/ggml-org/llama.cpp:full-cuda-b13642 | de22b0c5e170ffb8ba7b039fa5c0edad5c6b5aadd1dd780475299cf4624f0f38 | 3,735,243,969 | 37,580,963,840 |
| Native distributed runner | pytorch/pytorch:2.14.1-cuda12.6-cudnn9-runtime | 1262abc856a428933c0477b4be87079173a0b087b7691c47fcb396b7b5775c56 | 3,966,895,780 | 37,580,963,840 |

Required capacity = max(35 GiB, 4 × compressed layer bytes + 8 GiB).
Check both Docker storage and evidence filesystems **before pull**. The
estimate is conservative, not a promise to fit; a later Docker failure
remains a failure. A standard hosted runner with 42,378,903,552 free bytes
after cleanup is a possible candidate for llama.cpp and native distributed
runner, but deliberately fails vLLM and SGLang at this gate. Run each engine
separately, not all four on one shared disk. Do not relax the guard to claim
a pass. A source-only release with explicit unavailable engine OCI evidence
is preferable to an unverified binary release. The local workspace has no
Docker runtime and only approximately 19 GiB free: no actual OCI build,
test or scan was performed in this workspace.

Public upstream evidence:
* [vLLM v0.36.0 release](https://github.com/vllm-project/vllm/releases/tag/v0.36.0)
  and [Docker Hub tag](https://hub.docker.com/r/vllm/vllm-openai/tags?name=v0.36.0).
* [SGLang v1.0.1 release](https://github.com/sgl-project/sglang/releases/tag/v1.0.1)
  and [official installation/repository layout](https://docs.sglang.io/docs/get-started/install),
  [runtime tag](https://hub.docker.com/r/lmsysorg/sglang-runtime/tags?name=v1.0.1).
  The official release uses CUDA 13.4 Torch build; static metadata probe
  rejects a mismatch. The smaller runtime-specific repository is chosen.
* [llama.cpp b13642 release](https://github.com/ggml-org/llama.cpp/releases/tag/b13642)
  and [exact-tag CUDA Dockerfile](https://github.com/ggml-org/llama.cpp/blob/b13642/.devops/cuda.Dockerfile).
  The server-only container lacks Python, hence the full CUDA base is
  selected. Its config declares CUDA 12.8.1 and upstream commit
  b580dc116e822c85138c7dfcfc396ec60645cb23. The actual llama-server file hash
  is observed from this immutable image without executing the binary.
* [PyTorch official Docker image tag](https://hub.docker.com/r/pytorch/pytorch/tags?name=2.14.1-cuda12.6-cudnn9-runtime).
  Native collective runner uses an exact Torch 2.14.1 release / CUDA 12.6
  lane, whose static Torch version must match actual installed bytes.

A selected-image config digest is not a complete upstream legal or
vulnerability review. Follow [NVIDIA CUDA Toolkit EULA](https://docs.nvidia.com/cuda/eula/index.html),
[NVIDIA software licensing overview](https://www.nvidia.com/en-us/agreements/enterprise-software/nvidia-software-licensing-overview-and-faq/)
and each engine's exact-version license (vLLM / SGLang Apache-2.0,
llama.cpp MIT, Torch/NCCL and bundled vendor binaries separately licensed).
Review the upstream terms before pulling; do not publish or distribute
the resulting images. This audit adds original notices while retaining
any matching pre-existing /app notices. Full third-party notice/source
fulfillment and commercial rights still require independent review.

## Source-level CLI compatibility

vLLM 0.36.0 is explicitly handled: the old `--swap-space` CLI argument
is absent; do not substitute a different engine version. The exact source
defines no KV offloading by default (None), while zero is not None. The
allowlisted command uses negative BooleanOptionalAction flags for logging,
prefix and extensible cache; CPU weight offload and prefetch group size
are explicitly zero. See [arg_utils.py](https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/engine/arg_utils.py),
[cache.py](https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/config/cache.py),
[offload.py](https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/config/offload.py).
llama b13642 has RAM prompt cache enabled by default; the exact commit
branch disables that cache, idle-slot caching, checkpoints and unified
cache preemption. See [exact server args](https://github.com/ggml-org/llama.cpp/blob/b13642/tools/server/README.md).
SGLang uses a fixed explicit single-GPU command and no Radix cache; any
missing option on the exact reviewed runtime fails closed. Actual engine
help, GPU startup, model compatibility, and effective memory/cache
behavior still require separate real runtime acceptance. CPU audit does
not start the engine even for `--help`.

Dedicated engine evaluation images use a baked `evaluation-only:`
review reference which refuses inference startup. A production runtime
would require a *different*, independently approved and rebuilt contract.
Native runner image is labelled evaluation-only, and this audit invokes no
native collective. Existing explicit operator admission and GPU acceptance
requirements remain separate. No model is downloaded, no driver or runtime
license is represented as granted.

## Hosted/local disposable CPU runner instructions

Use the existing private hosted CI on Linux/amd64, per job, with local
Docker Unix socket. Explicit operator review of the selected public base
terms and isolated disposable CPU runner is required. Set up the exact
pinned Syft/Grype archives and fresh DB as in ci_cuda_worker_oci.sh, or:

```sh
set -euo pipefail
umask 077
work="$(mktemp -d "${RUNNER_TEMP:?}/gf-engine-tools.XXXXXX")"
cd "$work"
curl -fsSL --retry 2 --max-time 120 \
  https://github.com/anchore/syft/releases/download/v1.58.0/syft_1.58.0_linux_amd64.tar.gz \
  -o syft_1.58.0_linux_amd64.tar.gz
curl -fsSL --retry 2 --max-time 120 \
  https://github.com/anchore/grype/releases/download/v0.124.0/grype_0.124.0_linux_amd64.tar.gz \
  -o grype_0.124.0_linux_amd64.tar.gz
printf '%s  %s\n' 8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8 syft_1.58.0_linux_amd64.tar.gz | sha256sum -c -
printf '%s  %s\n' eac3d7bfde660dcf286c32da3e470e1dd957fe5fe31bf4b32967587b35fb28fe grype_0.124.0_linux_amd64.tar.gz | sha256sum -c -
tar -xzf grype_0.124.0_linux_amd64.tar.gz grype
GRYPE_CHECK_FOR_APP_UPDATE=false GRYPE_DB_CACHE_DIR="$work/db" "$work/grype" db update
cd "$GITHUB_WORKSPACE" # the approved, private checkout
# Run one matrix engine per clean disposable runner:
ENGINE=llama_cpp
python3 ci_engine_image_audit.py plan --engine "$ENGINE"
python3 ci_engine_image_audit.py run --engine "$ENGINE" \
  --evidence "$RUNNER_TEMP/gf-engine-$ENGINE" --db "$work/db" \
  --syft-archive "$work/syft_1.58.0_linux_amd64.tar.gz" \
  --grype-archive "$work/grype_0.124.0_linux_amd64.tar.gz" \
  --confirm-disposable-cpu-runner --confirm-public-base-evaluation-terms \
  --allow-pull
```

No registry pull occurs without explicit `--allow-pull`; preloaded locally
reviewed bases can be used. The only permitted pull is exact platform
manifest digest. Local probing sets network none, read-only filesystem,
nonroot UID1000, no GPU runtime/host mounts, no capability escalation,
and verifies no NVIDIA device nodes. It inspects package metadata and
Torch version AST, or hashes the llama binary, without importing engines.
Build runs offline, `--pull=false`, `--network=none`, fixed platform,
minimal source context and exact package metadata validation. Final probe
checks the same CPU metadata and notices, nonroot image/runtime entrypoint,
context hash and evaluation label; pinned Syft/Grype scan the actual local
OCI image ID with fresh DB and reject unknown/high/critical/ignored
vulnerability results, image/DB mismatch, incomplete Python inventory.

Retain the private JSON files under the configured evidence directory:
metadata, image-inspect, native Syft, CycloneDX, Grype, DB, and summary.
Never print full raw scanner JSON into a public log; no remote scanner
API. For actual pass/failure, preserve private evidence separately from
the source archive and report no GPU/production claim. Do not publish an
image or expose an engine API from this procedure.

## Local no-Docker verification

```sh
python -m unittest discover -s tests -p 'test_engine_image_audit.py' -v
python -m unittest discover -s tests -p 'test_serving_image.py' -v
```

The CPU test suite exercises every matrix plan, capacity gate, exact
base identity, real CLI context preparation/verification, tamper rejection,
negative metadata and evaluation startup refusal. Synthetic package
inventory tests are not real upstream package verification.

2026-12-27 diagnostic: CUDA Worker non-root import/30 exact packages
succeeded, but Syft failed exporting the real 6.80 GB OCI because the
disposable host was out of space. The CUDA audit now explicitly releases
only its verified ephemeral wheelhouse and BuildKit intermediate cache on
a confirmed GitHub-hosted disposable runner, checks remaining scan space,
then catalogs one native image pass to both Syft/CycloneDX formats.
No scanner filter or vulnerability threshold changes. A local operator
workstation never receives this automatic cleanup. The distributed base
was rejected for conflicting Python metadata; the probe reports exact
conflicting package names and versions before refusing to qualify.

The distributed repair gate is now separately specified in [distributed security remediation](distributed-security-remediation.md); old generic distributed image remains a failed historical evaluation and is not publishable.

### Hosted-container disk preflight
On an explicitly approved disposable private Buildkite Linux runner, the local
Docker daemon's root path can be unavailable inside the job container. The
optional preflight measures its backing capacity using a reviewed immutable
Ubuntu image on the exact same local overlay daemon, without host mounts,
privilege escalation, networking inside the child, or lowering disk thresholds.
The probe image is fetched separately before any large engine pull; the
expected project identity is explicitly configured by the operator, not embedded
in the product. Any inconsistent daemon path, storage driver, config digest,
or non-overlay child filesystem blocks the evaluation.

Docker Engine 29/containerd stores can report the exact single-platform manifest
digest as local image ID instead of the legacy config digest. The private
hosted runner therefore distinguishes these identities, accepts the exact
reviewed manifest only on the independently observed overlayfs store, preserves
the pinned config relationship, records the local identity kind and continues
to refuse arbitrary or cross-platform image IDs. There is no scanner suppression
or relaxed vulnerability gate. See Docker Engine containerd image store docs and
Moby issue #51934 for the distinction.

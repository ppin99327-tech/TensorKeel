# SGLang 1.0.1: release blocker and audited next path

**Status (2026-12-27): blocked, not qualified.** TensorKeel can still evaluate the
SGLang protocol and an externally managed, independently reviewed endpoint. Its
managed SGLang 1.0.1 runtime/image is **not** an approved deployment or release
artifact. Do not distribute it, quietly substitute an older engine, force a
conflicting wheel, or suppress findings to get a green status.

## Two independent blockers

1. The exact upstream Linux/amd64 runtime OCI manifest
   `sha256:a16ff533a5371d52e283766f4aac59e6b63c745fb61faec87f8ea0a0c3821c90`
   (config `sha256:98177bef0bcf2b9623abdb87115fb5ece1fad8ffd4f3047aacfe4890b7ab1a09`)
   has 15,712,444,773 compressed bytes. Its existing private CI gate requires
   71,439,713,684 free bytes. Hosted Docker storage exposed 52,182,528,000 bytes,
   even though the job filesystem had substantially more. Full product OCI
   build did not start. The separate upstream **base-only** registry scan
   reported 57 Critical, 911 High and 3,075 ignored matches in its raw result;
   that baseline is not a product runtime scan or an approved image. Preserve
   the original scan and identity, and never reduce either the disk or finding
   gate to pass. The numbers describe the upstream base observation only.
2. A clean-room Ubuntu base does not remove the following mandatory dependency
   conflict. The actual official CP312 Linux x86_64 SGLang wheel has SHA-256
   `5afc54852b2842395dbac8ab3ac5fb8f87442a1ce0d2dac2accb1009c8d6ab15`
   and size 48,185,563 bytes. On the CPU runner the bytes were downloaded and
   checked against the PyPI file record. PyPI lists no publishing provenance
   attestation for this release: the hash binds bytes, not the upstream build
   process. The wheel was neither installed nor
   imported. Its `METADATA` (SHA-256
   `61a07b371f0d8ff0781a8dd4eb92dbdf2d1d4f07020ce001e2ca60b7a31e5a0b`)
   requires **`pillow<13`**, Torch 2.15.0, Transformers 5.19.0, Torchaudio 2.11.1,
   Torchvision 0.29.2 and `cuda-toolkit[nvcc]`. The official version-tag source
   and current main source both retain the Pillow bound for Rust multimodal
   bicubic compatibility. A forced Pillow 13 repin would therefore violate
   the official dependency contract and risk changed model preprocessing.

The official PyPI Simple index had no published stable Pillow release between
12.3.0 and 13.0.0 as of the check. The published critical
[GHSA-8g5g-8vmr-9782 / CVE-2026-112403](https://github.com/advisories/GHSA-8g5g-8vmr-9782)
record lists affected Pillow through 12.3.0, first fixed in 13.0.0. The exact
Pillow 12.3.0 PyPI vulnerability list corroborates that fixed version. These
constraints have no common published stable candidate. Pillow 13.0.0 fixes
that advisory, **not every advisory**: PyPI still reported
GHSA-rr9w-vmjp-9cg9 at the observation. No claim is made of a clean Pillow 13
or SGLang image from package metadata alone.

There is a second mandatory dependency blocker even if the Pillow cap is
fixed: `transformers==5.19.0`. The authoritative
[GHSA-p9cj-vqc4-6qf6 / CVE-2026-145808](https://github.com/advisories/GHSA-p9cj-vqc4-6qf6)
reports High severity (CVSS 8.7), affects Transformers before 5.25.0 and first
fixes it in 5.25.0. The version-specific PyPI record confirms this advisory.
The advisory concerns Transformers' own server model-pin enforcement. Not
exposing that server route does not remove the installed vulnerable package
from the strict finding gate. Both dependency constraints require independent
upstream compatibility review; 5.25.0 is not automatically considered a fully
qualified Transformers runtime.

The previous official SGLang 1.0.0 metadata has the same `pillow<13` bound.
Although older 0.5.23 and 0.5.22 PyPI metadata does not impose that upper bound,
the [1.0.0 security release notes](https://github.com/sgl-project/sglang/releases/tag/v1.0.0#security)
include credential redaction and important route/API authorization fixes. A
casual downgrade is not an enterprise security solution. A separately
reviewed backport would need a full source, dependency and runtime acceptance;
no such backport or compatible release has yet been built or certified.

## Reproduce the dependency evidence without image layers or runtime execution

Download the public metadata via HTTPS into a **new private** local directory
(e.g. `$PWD/sglang-public-evidence` outside the source tree). Do not supply
credentials, model weights, or customer data. Keep the wheel outside the
source archive; code below does not install or execute any wheel code.

```sh
set -eu
umask 077
mkdir sglang-public-evidence
D="$PWD/sglang-public-evidence"
curl --fail --silent --show-error --location --max-time 120 \
  https://pypi.org/pypi/sglang/1.0.1/json -o "$D/sglang-pypi.json"
curl --fail --silent --show-error --location --max-time 120 \
  -H 'Accept: application/vnd.pypi.simple.v1+json' \
  https://pypi.org/simple/sglang/ -o "$D/sglang-index.json"
curl --fail --silent --show-error --location --max-time 120 \
  -H 'Accept: application/vnd.pypi.simple.v1+json' \
  https://pypi.org/simple/pillow/ -o "$D/pillow-index.json"
curl --fail --silent --show-error --location --max-time 120 \
  https://pypi.org/pypi/pillow/12.3.0/json -o "$D/pillow-12.3.0.json"
curl --fail --silent --show-error --location --max-time 120 \
  https://pypi.org/pypi/pillow/13.0.0/json -o "$D/pillow-13.0.0.json"
curl --fail --silent --show-error --location --max-time 120 \
  -H 'Accept: application/json' \
  https://api.github.com/advisories/GHSA-8g5g-8vmr-9782 \
  -o "$D/ghsa-8g5g-8vmr-9782.json"
curl --fail --silent --show-error --location --max-time 120 \
  https://pypi.org/pypi/transformers/5.19.0/json -o "$D/transformers-5.19.0.json"
curl --fail --silent --show-error --location --max-time 120 \
  https://pypi.org/pypi/transformers/5.25.0/json -o "$D/transformers-5.25.0.json"
curl --fail --silent --show-error --location --max-time 120 \
  -H 'Accept: application/json' \
  https://api.github.com/advisories/GHSA-p9cj-vqc4-6qf6 \
  -o "$D/ghsa-p9cj-vqc4-6qf6.json"
W=sglang-1.0.1-cp312-cp312-manylinux_2_34_x86_64.whl
curl --fail --silent --show-error --location --max-time 300 \
  "https://files.pythonhosted.org/packages/e7/a0/9180b22702c68d9eb40a98b51007d1157006e238380f8f914f438ba64ce9/$W" \
  -o "$D/$W"
# Run from the exact source directory (D points outside source).
python3 ci_sglang_blocker.py --evidence-dir "$D"
```

Expected exit is 2 with `BLOCKED_NO_OFFICIAL_COMPATIBLE_PATCHED_PILLOW_RELEASE`
if the exact official wheel and dependency/advisory records still agree.
Changed/malformed records or inputs return `REVIEW_REQUIRED` and exit 2. Neither
result is a security scan, engine launch, or release pass. The report records
all metadata input hashes; its raw sources are public metadata, not a signed
attestation of arbitrary local JSON. Re-fetch from the named official URLs
for each independent review. No remote scanner API or package resolver runs.

The dedicated `serving_image` contract now prevents this known SGLang release
(including simple local-version aliases) or exact upstream base from becoming
an ordinary production-serving contract. An evaluation-only context can still
be prepared for auditing, but its existing runtime gate refuses startup before
reading the model, secrets, querying any GPU, or importing the engine. A
hypothetical future release with a different reviewed image is not blanket
blocked, nor is schema acceptance proof that it is safe.

## Feasible clean-room path, conditional on a compatible reviewed release

**Do not build the official 1.0.1 wheel with forced dependencies.** First require
a newer immutable official release with updated compatible Pillow and
Transformers metadata, or
an explicitly authorized fork with a distinct release identity, source diff,
provenance/notice review, and image preprocessing numerical regression tests.
The current main source still documents why the Pillow bound exists; simply
editing wheel `METADATA`, using `--no-deps` against an unsolved dependency graph,
relabeling an old version, or leaving a vulnerable wheel present only off the
import path is unacceptable.

Then qualify a clean, minimal Linux/amd64 lane:

- Begin from the already-reviewed exact Ubuntu 24.04 platform manifest with
  the dated, signed Ubuntu archive snapshot and verified keyring (same method
  as the hardened CUDA-worker lane). Install only required OS runtime libraries
  determined from the actual wheel ELF closure/build requirements, not a full
  desktop/driver or SDK image. A private evaluation build uses a non-root final
  process, read-only runtime root, a separate Python 3.12 venv and no package
  downloads after the context is pinned. Use CPU-only probes before model/GPU
  acceptance.
- Resolve the complete transitive runtime dependency set with no unrelated
  extras, including FlashInfer, SGLang kernels, required CUDA compiler/JIT
  runtime and previously selected compatibility constraints. For the current
  1.0.1 source the upstream explicitly chooses its official PyTorch CUDA 13.4
  index for Torch/Torchaudio/Torchvision: the standard PyPI Torch wheel targets
  CUDA 13.2, so it is not interchangeable. For a future version, re-observe the
  exact documented platform and CUDA minor. Use package-specific explicit index
  routing (not indiscriminate multi-index fallback), exact wheel SHA-256 and
  reviewed license/provenance; no unreviewed sdists, arbitrary dependency
  overlays or ABI substitutions.
- Materialize a complete hash-locked wheelhouse in the disposable CPU lab,
  verify every wheel and native library identity, and check observed compressed
  and uncompressed space before OCI build/scan. Do not assume that a minimal
  image fits 52 GB just because the upstream SGLang package wheel is 48 MB:
  large Torch, CUDA, compiler and kernel artifacts are separate dependencies.
  Require the actual disk preflights rather than the nominal work volume. Use
  an immutable verified minimal base and network-none offline install stage;
  run dependency consistency (`pip check`) and inventory all Python and OS
  packages (including private/native files). A container with excluded or
  hidden scanner findings fails.
- Build an actual non-root **evaluation-only** image, verify exact notices,
  final runtime metadata, CLI flags, no NVIDIA device exposure and no model
  service start. Retain Syft/CycloneDX, Grype and fresh DB identity, with zero
  Critical/High/Unknown/ignored matches. Only then separately qualify a real
  GPU/model, preprocessing outputs, performance and legal distribution rights.
  Do not infer compatibility on T4/A100/H100/H200/L4/L40S from a package tag.

Until these conditions are met, the source preview should explicitly omit the
known blocked SGLang managed image and advertise only protocol integration,
not engine-ready distribution. An independently approved private TLS endpoint
is another integration topology, not a workaround to bypass qualification of a
known vulnerable deployment.

Official sources:
- [SGLang 1.0.1 PyPI release/file record](https://pypi.org/project/sglang/1.0.1/#files), [v1.0.1 source dependency definitions](https://github.com/sgl-project/sglang/blob/v1.0.1/python/pyproject.toml), [main source](https://github.com/sgl-project/sglang/blob/main/python/pyproject.toml).
- [SGLang 1.0.0 security release notes](https://github.com/sgl-project/sglang/releases/tag/v1.0.0#security), [0.5.23 source dependency definitions](https://github.com/sgl-project/sglang/blob/v0.5.23/python/pyproject.toml).
- [Pillow release history](https://pypi.org/project/pillow/#history), [Pillow 13.0.0 security notes](https://pillow.readthedocs.io/en/stable/releasenotes/13.0.0.html), [critical advisory](https://github.com/advisories/GHSA-8g5g-8vmr-9782).
- [Ubuntu signed archive snapshots](https://snapshot.ubuntu.com/), [NVIDIA CUDA EULA](https://docs.nvidia.com/cuda/eula/index.html). Runtime/model redistribution and formal patent/license review remain independent of software acceptance.

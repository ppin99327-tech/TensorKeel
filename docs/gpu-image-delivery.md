# GPU Worker image preparation and acceptance

This is an operator-controlled **candidate** workflow, not a published or
scanned GPU image. No remote engine, download, model distribution, GPU rental
or registry push occurs by default. The CUDA profile starts with 28 official wheels
from the historical A100 runtime, substitutes the exact candidate-only
`setuptools==84.1.0` security pin, and adds reviewed typing-extensions and pip.
The historical `78.1.0` wheel is rejected for new image contexts: live PyPI
version metadata listed CVE-2025-47273, CVE-2026-59890 and GHSA-xmj3-9gf7-h52w,
while the 84.1.0 exact-release metadata reported no listed advisory. This
is only a package advisory query, not an image scan. Historical A100 evidence
remains unchanged; the new image has not been built, scanned or GPU-tested.
The vLLM profile requires a separately reviewed immutable upstream image and
a JSON file declaring python (3.12), torch, cuda, vllm and transformers exact
versions. Base images and model/driver/runtime rights require review.

1. Prepare an isolated local Linux/amd64 engine with a reviewed immutable base
   already loaded. Obtain the licensed wheel files and verify their sources.
   `python3 gpu_image_delivery.py plan --profile cuda --base <repo@sha256:digest>`
   prints the exact required wheel inventory without downloading.
2. `python3 gpu_image_delivery.py prepare --profile cuda --base <repo@sha256:digest> --wheelhouse <local-dir> --output <new-dir>`
   creates an allowlisted context, excludes model weights/config/secrets, checks
   every wheel name, version and hash. For vLLM substitute `--profile vllm`
   and `--runtime-spec <reviewed.json>` for the wheelhouse.
3. `python3 gpu_image_delivery.py verify --context <new-dir>` rechecks the
   manifest against the reviewed checkout.
4. An authorized disposable local runner may execute
   `python3 gpu_image_lab.py --context <new-dir> --tag gpu-fabric-local:review1 --evidence <new-evidence-dir> --db <prepared-grype-db> --syft-archive <reviewed-linux-amd64-archive> --grype-archive <reviewed-linux-amd64-archive> --confirm-disposable-local-runner`.
   Requires pinned scanner archives, fresh DB (<72h), nonroot image, exact
   runtime imports and OS/Python inventories. High, critical, unknown and
   ignored matches fail the gate. Local config hash is not registry digest.
   Keep immutable raw evidence for review; no auto-signing or publication.
5. A separate real whole-card NVIDIA test must validate GPU allocation,
   CUDA calculation, supported vLLM model start, lease/receipt, failures
   and measured latency/throughput. No MPS/MIG, CUDA interception or VRAM swap.
   Image entrypoint checks TLS, fixed backend and reviewed local model
   artifact configuration and runs a tiny GPU calculation before launch.

Passing offline preparation is not image validation; importing packages
without GPU is not actual GPU execution. Production registry provenance, full
dependency rights, FTO and live hardware/runtime tests are separate gates.


## Separate no-GPU CPU-runner image qualification

This is not a substitute for the real GPU acceptance gate. Do not run it in
an ordinary metered push workflow or use GPU credits. A fresh disposable
Linux/amd64 **CPU** runner with a local Docker Unix socket, BuildKit, enough
authorized local disk, a preloaded reviewed base digest, and a separately
reviewed runtime contract is sufficient in principle. No GPU devices are
passed to the import probe (no `--gpus`, no `--gpu`).

For CUDA, public HEAD metadata of the reviewed historical wheel URLs was
checked on 2026-12-27. The 26 known compressed wheel sizes alone total
3,654,447,187 bytes (about 3.65 GB), before one unresolved historical wheel's
size and the candidate setuptools/pip/typing-extension wheels. Preparing
the verified context duplicates the wheelhouse; installed libraries,
BuildKit layers and scanner caches need additional space. Conservatively
require **at least 35 GiB free** on the local builder and a separately
authorized download/cache budget; do not presume a 14 GiB standard hosted
runner can complete this build. This is a planning lower bound, not a
measured build footprint.

For vLLM, `prepare` needs no wheelhouse; it overlays code on an already
approved runtime image. The candidate currently does not supply an approved
vLLM manifest digest/exact installed package specification. Choose neither
a mutable tag nor a guessed version. Obtain and review a compatible
immutable base first, inspect its compressed layer sizes and installed
runtime (Python 3.12, x86_64 glibc, torch compiled CUDA, vLLM, transformers),
and verify available space for unpacked layers and scanning. Vendor/model
licenses still require approval.

After the operator supplies those inputs, use the existing narrow context
and strict local engine lab (all paths are approved local files):
```sh
# CUDA: use the reviewed immutable Python/glibc base and verified wheelhouse.
python3 gpu_image_delivery.py prepare --profile cuda --base "$REVIEWED_BASE" \
  --wheelhouse "$VERIFIED_WHEELS" --output "$RUNNER_TEMP/gf-gpu-context"
# OR vLLM: use the approved immutable upstream runtime and exact JSON contract.
# python3 gpu_image_delivery.py prepare --profile vllm --base "$REVIEWED_BASE" \
#   --runtime-spec "$REVIEWED_RUNTIME_SPEC" --output "$RUNNER_TEMP/gf-gpu-context"
python3 gpu_image_delivery.py verify --context "$RUNNER_TEMP/gf-gpu-context"
timeout --signal=TERM --kill-after=30s 20m python3 gpu_image_lab.py \
  --context "$RUNNER_TEMP/gf-gpu-context" --tag gpu-fabric-local:cpu-scan \
  --evidence "$RUNNER_TEMP/gf-gpu-evidence" --db "$REVIEWED_GRYPE_DB" \
  --syft-archive "$REVIEWED_SYFT_ARCHIVE" --grype-archive "$REVIEWED_GRYPE_ARCHIVE" \
  --confirm-disposable-local-runner
```
The lab uses preloaded reviewed image only, no pull/push, offline build RUN,
nonroot image and no external scanner service. Keep the raw JSON evidence
locally/private. The CPU probe imports torch and checks compiled CUDA version
plus exact package metadata (vLLM and Transformers included for that profile);
it does **not** prove vLLM import/startup on a GPU, allocations, kernel
execution or throughput. A successful result reports `gpu_validated: false`.
The local disposable builder used for this preview has no Docker executable
or Docker Unix socket. No current CUDA or vLLM image was built or scanned.

# llama.cpp server-only security repair (private engineering evaluation)

The 0.43 full-cuda-b13642 evaluation ran an actual OCI build and complete
Syft/Grype scan. It found 24 unsuppressed High vulnerability matches and
additional scanner-default ignored matches for Linux development headers
(351 High, 18 Critical). That image is blocked. These are package-level
matches, not confirmed exploitability of the llama.cpp inference code.

Use the same upstream release/revision, server-only server-cuda-b13642
linux/amd64 manifest sha256:4370d077ddbb5aa356a80d20dba8c09a6bc5e133fb0920f8cd75dba645b11f63.
Its public compressed layer total is 2,671,474,458 bytes, versus
3,735,243,969 for full-cuda (28.5% smaller). The full image additionally
installs model-conversion dependencies; this dedicated runtime does not need
them. [Official build stages](https://github.com/ggml-org/llama.cpp/blob/b580dc116e822c85138c7dfcfc396ec60645cb23/.devops/cuda.Dockerfile).

The candidate upgrades Ubuntu packages from the fixed official 2026-12-26
archive snapshot using the existing Ubuntu archive keyring; no third-party
APT repositories, signature disabling, vulnerable-match suppression or
arbitrary source installation. Install only Python 3 standard-library
runtime for the private TLS wrapper, not pip/Transformers/Torch. Pin the
exact upstream base and binary, validate non-root execution, preserve
notices, inventory every installed Debian package and scan the actual
image. No model, inference execution or GPU access takes place. The
runtime spec intentionally refuses inference until separately reviewed
and rebuilt under an authorized production review.

Run on a disposable Linux/amd64 CPU host with sufficient disk and a
local Docker socket. ci_llama_hardened.py plan lists immutable
inputs; prepare produces verified context; run checks the actual OCI
and strict scanner result, with explicit confirmation flags. No registry
push. Any High/Critical/Unknown or ignored finding blocks qualification.
A successful result does not prove patent clearance, license clearance
or GPU compatibility. The scanner does not certify the host kernel/driver.

Previous ci_engine_image_audit.py full-cuda lane remains available as
historical evaluation; hardened lane is the proposed release gate.
Do not select this new image for live service until actual build, scan,
license and real NVIDIA inference acceptance all pass.

## Actual successful historical repair (2026-12-27)

The 0.43 repair image was built and inspected on an isolated hosted CPU
runner. The non-root runtime check and exact llama-server binary identity
passed. Native Syft/Grype inventory recorded 423 packages, 421 OS and 2
Python metadata packages, with 0 Critical, 0 High, 0 Unknown and 0 ignored
matches; 3,557 Medium, 48 Low and 14 Negligible remain for review. OpenSSL
and APT were updated from the signed snapshot and development Linux headers
were not installed. See [sanitized exact-image evidence](evidence/llama-security-repair-2026-12-27.json).
The local image ID and historical source are bound in the record. This
is not a scan of a later modified TensorKeel 0.44 image or GPU inference.

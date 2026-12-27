# Private hardened native distributed image evaluation

## Failure reproduced and intended repair

Actual 0.43 upstream Torch image metadata inspection failed on three
simultaneously installed distro/local Python tool versions:

| Distribution | Ubuntu Python | locally installed |
|---|---:|---:|
| pip | 24.0 | 26.2.1 |
| setuptools | 68.1.2 | 81.0.0 |
| wheel | 0.42.0 | 0.48.0 |

The official [PyTorch v2.14.1 Dockerfile](https://github.com/pytorch/pytorch/blob/v2.14.1/Dockerfile)
installs Ubuntu's Python/pip and separately installs Python wheels while
ignoring installed packages. Do not hide those duplicate metadata entries:
they unnecessarily enlarge attack surface and make identity checks
ambiguous. This is an actual package layering problem, not an NCCL failure.

The only base admitted for this repair is immutable Linux/amd64
`pytorch/pytorch@sha256:1262abc856a428933c0477b4be87079173a0b087b7691c47fcb396b7b5775c56`,
with exact config digest
`sha256:00a378a42c3234d9f70fe71bdf91869535059fd3126880d39ffdf6ee5fcad7c3`.
The public base is 3,966,895,780 compressed bytes, Ubuntu 24.04, Torch
2.14.1 CUDA 12.6. The pinned manifest and config came from official
registry metadata, not a mutable latest tag.

1. Inspect actual base as UID1000, no network/device/host mount. Preserve
   all importlib.metadata rows and paths plus dpkg package versions.
   Require exactly the known three duplicate version pairs, each one in
   Ubuntu /usr/lib/python3/dist-packages and one in reviewed local Python
   locations. Other duplicates or an unexpected base are blockers.
2. Use the fixed [Ubuntu archive snapshot](https://snapshot.ubuntu.com/)
   at `20261226T000000Z` with explicit noble, noble-updates,
   noble-security signed-by Ubuntu archive keyring. Existing third-party
   apt sources are not used. Mandatory signatures/TLS remain enabled;
   no disabled validity/authentication check. Upgrade the installed OS
   packages without autoremove.
3. Simulate removal of **only** python3-pip, python3-setuptools,
   python3-wheel. Parse actual apt operation lines with
   distributed_apt_guard.py and reject any other removal, installation,
   configuration, missing or duplicate operation. Then perform the exact
   purge with autoremove disabled and independently confirm dpkg no
   longer records any of those three installed.
4. Repair the remaining local pip and setuptools with exact public wheels,
   whose SHA-256 values are already in the reviewed CUDA worker overlay:

   * [pip 26.3.1](https://pypi.org/project/pip/26.3.1/):
     `5a08f47025d7d2502ca1434017098ba9ad26ab253cbfde8065aa4accc0d22afb`
   * [setuptools 84.1.0](https://pypi.org/project/setuptools/84.1.0/):
     `5231689c6ac8156cd155cfb98c3fd6fb252c3e7e9bd3d78b64d3c55f132624c9`

   The disposable CPU runner downloads only these two public wheels,
   verifies exact hash and root metadata via the repaired wheel parser,
   and includes the contents in the hashed build context. Installation
   uses BuildKit read-only bind mount, network none, exact hashes,
   no dependencies or source packages, no cache. The local wheel
   0.48.0 remains; no unreviewed local Python package change. Run pip
   check. The actual vulnerability scanner, not the version number,
   determines whether these choices are sufficient.
5. Preserve any pre-existing upstream /app notices before source overlay,
   and verify exact original source notices inside final image. Source
   and wheelhouse integrity are verified before/after build. Do not
   interpret retained notices or an engineering pass as permission to
   redistribute proprietary layers or CUDA software.
6. Bake a root-owned mode-0444 /app/distributed-evaluation-only marker. Both run_node and rank_execute check marker presence (including symlinks) before plan processing, GPU queries or Torch import; no flag or environment override. The CPU probe verifies the marker and actual execution refusal. Only a separately reviewed/rebuilt runtime omitting this marker can launch ranks. Run a real nonroot CPU probe, read-only root, no network, no driver
   devices, no capabilities. Import Torch/native runner, confirm
   CUDA 12.6 was compiled into Torch, GPU unavailable, distributed/Gloo/
   NCCL backends compiled, and actual CPU integer matrix multiplication
   equals [[19,22],[43,50]]. No NCCL process group or collective is started,
   no GPU execution, model weights or engine service.
7. Create one native Syft inventory and CycloneDX SBOM in one scanner
   invocation; evaluate all installed Python and OS package/version
   records against full native SBOM and exact local OCI image identity.
   Fresh Grype DB and unchanged DB identity, no ignored or filtered
   matches; high, critical, unknown severity all block. Do not erase
   vulnerability evidence if the repaired image has another blocker.

## Explicit disposable evaluation run

Initial free disk >=35 GiB on evidence and Docker storage filesystems.
Postbuild scan gate is stricter: actual image decompressed size ×2 +4 GiB
available on Docker/evidence/tmp filesystems. Optional builder-cache
cleanup is permitted only on an explicitly approved GitHub-hosted
disposable runner with an owned temporary context and verified final
image. It prunes only Docker **build cache**, not images, containers,
volumes or user files; re-check final image ID before scanning. No
capacity threshold relaxation.

The root private workflow sets up the already-pinned Syft 1.58.0 and
Grype 0.124.0 archives, verified SHA and fresh advisory DB as documented
in docs/engine-oci-audit.md. Run:

```sh
python3 ci_distributed_hardened.py plan
python3 ci_distributed_hardened.py run \
  --output "$RUNNER_TEMP/gf-distributed-repair-evidence" \
  --db "$work/db" \
  --syft-archive "$work/syft_1.58.0_linux_amd64.tar.gz" \
  --grype-archive "$work/grype_0.124.0_linux_amd64.tar.gz" \
  --confirm-disposable-cpu-runner \
  --confirm-public-base-evaluation-terms \
  --confirm-disposable-hosted-cleanup
```

Prepare and inspect source-only offline context (not build-ready):

```sh
python3 ci_distributed_hardened.py prepare --output /tmp/gf-dist-source-context
```

If an operator supplies a local wheelhouse containing exactly the two
reviewed wheels, add `--wheelhouse /path/to/reviewed-wheels` to prepare
a verified build-ready context. Nothing is downloaded by prepare.

Retain private evidence: plan, preflight, base-inventory, build log
(bounded tail), actual image-inspect, runtime-inventory, disk gate,
native Syft, CycloneDX, Grype, DB and final hash-bound summary. A failed
apt guard, wheel install, real CPU probe, disk preflight, SBOM identity
or vulnerability gate remains a failure, not a release pass.

## Acceptance boundary

Offline repair tests validate known-vs-unknown duplicate origins,
canonical exact context and tamper rejection, simulated purge guard,
final duplicate/driver/CPU/backend checks and hosted cleanup guard.
No actual OCI build, apt mutation or Torch/NCCL run was performed in
the local no-Docker environment. The actual hosted CPU job must succeed
before claiming the hardened image built and scanned. Even a passing
CPU job verifies compiled support only, not real NCCL, GPU, RDMA, 128-card
acceptance, commercial license, FTO or publication authority. Consult
the formal platform release gates and exact third-party license terms.

### Second strict scan remediation (not yet qualified)

The first real repaired image removed duplicate distro packaging tools and passed the nonroot CPU Torch reference probe, then the complete strict scan blocked promotion: 13 Critical and 53 High matches (Pillow, dnspython, certifi, filelock, uv) and 1,750 default-ignored Linux headers matches, including 18 Critical and 351 High. The original raw scan is retained; no ignore policy was added. The new candidate updates the five affected Python packages to exact official PyPI wheels matching reported fix versions, retains all other local Python package identities, and uses an apt simulation restricted to already-reviewed distro package duplicates and compile-time header packages. No runtime libc/Python/CUDA/RDMA package removal is permitted; all removed OS packages must match the reviewed allowlist. CPU Torch, pip dependency compatibility and full scan are still mandatory. No real GPU/NCCL execution or commercial clearance is implied.

## RC2 exact-filelock correction; unresolved Pillow remains a release blocker

Fresh official PyPI exact-version metadata on 2026-12-27 found the previous
repair pin filelock 4.2.1 had 30 non-withdrawn advisories; their listed fixes
were 4.3.0 (29) and 4.2.12 (one). Count is not severity. The new exact
filelock 4.6.1 universal wheel, MIT, Python >=3.11, no runtime dependencies:

- [Official release metadata](https://pypi.org/pypi/filelock/4.6.1/json),
  [release files](https://pypi.org/project/filelock/4.6.1/#files)
- SHA-256 `0f1ee9110f1af1516e3261b747b6b0e37329f441130399837c305e1d1344a091`
- No listed active PyPI advisories at this observation. Exact wheel bytes and
  wheel METADATA verified without installation. The same version/hash occurs
  in the historical single-card A100 Torch 2.14.1+cu126 lock; that historical
  installation does not qualify this different distributed OCI.
- The source lock and the independent expected-wheel mapping both require the
  matching new pin. Do not reuse an old built image or edit historical records.
  Actual immutable base→final inventory, pip check, full uncensored OCI scan,
  and real hardware/distributed acceptance remain required.

**Pillow 13.0.0 remains blocked.** Official PyPI lists 13.0.0 as latest with one
active advisory, [GHSA-rr9w-vmjp-9cg9 / CVE-2026-137940](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9)
(MEDIUM severity, <=13.0.0, no patched published version at this observation).
The all-lock public advisory gate refuses every active advisory regardless of
severity. No suppression, forced unsupported downgrade, or release claim.
The distributed candidate is an evaluation-only upstream Torch-derived OCI.
The official [v2.14.1 Dockerfile](https://github.com/pytorch/pytorch/blob/v2.14.1/Dockerfile)
includes TorchVision; [TorchVision 0.29.2 metadata](https://pypi.org/pypi/torchvision/0.29.2/json)
requires Pillow. Simply dropping the Pillow overlay leaves the already
observed vulnerable base package in place. Removing local packages would also
violate this image's reviewed inventory and may break upstream runtime
dependencies. A separately reviewed minimal Torch-only image would require
an independent complete dependency closure, immutable build, pip check, CPU
probe and actual uncensored scan; it is not accomplished by claiming
text-only source support. Preserve the existing no-loss and evaluation-marker
guards. The source-only technology preview does not bundle these wheels or
OCI artifacts, but the current strict repository-wide all-lock CI check
remains red while this unresolved optional image dependency is pinned.
No public source, OCI, model, runtime, or commercial rights are inferred.

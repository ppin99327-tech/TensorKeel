# Exact vLLM v0.36.0 upstream dependency and OCI diagnostic

Status: **BLOCKED for production or a qualified release.** Actual Buildkite
#5 established package metadata, native ownership and apt simulation only;
this work independently verifies upstream reasons, prepares an offline
normalization lane, and tests the guards. No new hosted job, model download,
GPU or paid use was performed. Exact upstream image:

- Manifest: `sha256:c2e25b009b8319d13555ef770547208444d6d5d8ab6eed6ef407871863a32ec1`
- Config: `sha256:380b6a69931187a6cd7f35f5b522ea5bd11e5e2076aa68219f9f199ad7698fe9`
- Historical private hosted inventory SHA256:
  `e3095031fde0de6760975d97eb9889a101fbdc686ef066954008e05eba6cd553`
- Official source tag resolves to commit
  `770a0d5eab903ce8c34f7fd24334cb190dabae94`.

## Root cause and official evidence

| Actual pip check failure | Official reason / decision |
|---|---|
| NIXL 1.5.2 requires nixl-cu12, absent | CUDA13 image intentionally removes the CUDA12 variant (Dockerfile 1283–1296). Do not install an irrelevant CUDA12 wheel to satisfy metadata. |
| LMCache 0.5.8 requires OTel API <=1.40.0 but 1.45.2 installed | Core vLLM requires API/SDK >=1.45.1; official connector overrides retain security floors. No safe intersection for these constraints. |
| LMCache requires OTel Prometheus exporter <=0.61b0 but 0.66b2 installed | Same official override; do not downgrade one element of a coupled telemetry stack. |
| Torch 2.14.0+cu132 requires NCCL2.30.7 but 2.32.3 installed | Upstream Dockerfile expressly overrides NCCL to correct P2P IPC registration reuse across multiple VMM segments, plus DeepEPv2/EFA constraints. Do not regress NCCL to make pip metadata tidy. |

All four relationships are in upstream's own deliberately unmet list in
`tools/kv_connector_lock.py`. Upstream's choice is not our release waiver.
Its optional connector dependencies are installed under a build switch; removing
LMCache or NIXL from a derivative could remove these respective metadata
conflicts but would remove features, requires full installed reverse-dependency
and import/runtime verification, and does not solve Torch/NCCL. We do not
remove them or claim compatibility of the intentional overrides. A safely
reconciled future upstream stack/wheel, actual qualification and real
hardware coverage are needed before this production lane changes.
The release-common requirements also document a bounded setuptools range
that excludes later security fixes; a current strict image scan is necessary,
not a reputation-based pass. Sources (directly retrieved official bytes):

| Official source | SHA256 |
|---|---|
| [Git tag object](https://api.github.com/repos/vllm-project/vllm/git/ref/tags/v0.36.0) | 1480f29bbb42db3670aa671f8285ba8b92a3d193377edadc5860186f9d5651ac |
| [Dockerfile](https://raw.githubusercontent.com/vllm-project/vllm/v0.36.0/docker/Dockerfile) | 57706de6d41f75e5dc44eca6399161cc86e3612d91b79443cd728f46efe61125 |
| [common dependencies](https://raw.githubusercontent.com/vllm-project/vllm/v0.36.0/requirements/common.txt) | dd1bc332dee1e3de9dc9ec396a355ca0de8043edfa91ceb1c1e3e0c4672ac617 |
| [CUDA dependencies](https://raw.githubusercontent.com/vllm-project/vllm/v0.36.0/requirements/cuda.txt) | a6eef0f8b81bbf731bbb2d9d2e1f5842b6e524bccbc0b330664e88afb247ff33 |
| [Optional connectors](https://raw.githubusercontent.com/vllm-project/vllm/v0.36.0/requirements/kv_connectors.txt) | 71a368053e0073bab08d5556966f02f8b524a75fa6a8e4d0b2559c7c875db887 |
| [Connector overrides](https://raw.githubusercontent.com/vllm-project/vllm/v0.36.0/requirements/test/kv_connectors_cuda.overrides) | e0ff698003ea20ac7a785f6caac1d8b240b28b567ac56ce0c2920996be2d7c31 |
| [Upstream allowed unmet pairs](https://raw.githubusercontent.com/vllm-project/vllm/v0.36.0/tools/kv_connector_lock.py) | 7b4c44089465c2f6ac07e072b4afb8a1f6af2b0aa2032e9f7b55a3a6359ebf79 |

## Isolated apt normalization

Actual diagnostic saw cryptography version 50.0.1 and PyJWT 2.15.1 in
the local Python3.14 dist-packages, installed by uv with RECORD. The distro
Python3 package paths still contain cryptography 41.0.7 in two metadata
locations and PyJWT 2.7.0. All five precise paths and actual package versions
are hard-coded in the guard. Apt simulation must remove exactly seven
approved packages (the two obsolete distro libs, and five verified
reverse dependencies) with no extra remove/install/configuration. It must
not autoremove, upgrade, download or access network. Since this diagnostic
does not update OS packages, it is not a vulnerability repair claim.
Post-purge compares all native installed package names/versions and all Python
metadata identities, owners, paths, install markers and bounded metadata
hashes. Only distro metadata proven owned by the approved purge set can
disappear; every local metadata record must remain identical. No Python
wheel metadata editing, pip installation or CUDA/OTel changes.

The resulting image's normal entrypoint always exits failure. CPU-only
audit override reads the report, no model or engine execution. Four exact pip
failures must still be present in full; additional conflicts stop the lane.
The report retains raw pip stdout/stderr and explicitly reports the strict
dependency gate false. Full current Syft native and CycloneDX SBOM and Grype
scan can be attempted only after conservative disk preflights. Scanner
records remain private and are bound to local image ID and fresh pinned DB.
If high/critical/unknown is zero in that scan, this is still not dependency,
production, commercial, or GPU qualification. The root's disposable-hosted
budget and private artifact upload controls remain mandatory.

Use from the integrated repo on an already authorized local/private CPU
runner with pinned scanner archives and fresh local database. No paid/GPU
provisioning:

```sh
python3 ci_vllm_normalization.py \
  --output "$RUNNER_TEMP/vllm-normalization-evidence" \
  --db "$work/db" \
  --syft-archive "$work/syft_1.58.0_linux_amd64.tar.gz" \
  --grype-archive "$work/grype_0.124.0_linux_amd64.tar.gz" \
  --confirm-disposable-cpu-runner --confirm-public-base-evaluation-terms
```

Preloaded pinned base required unless explicit `--allow-pull` is authorized.
Exit 2 after a completed diagnostic deliberately preserves release blocking;
exit 1 on execution/integrity error. Check summary and raw files, not exit
code in isolation; scan can be disk-preflight blocked even with apt verified.
Do not downgrade the dependency gate or fabricate scan qualification to turn
this status green.

Production runtime guard differential blocks this exact digest or vLLM
0.36.0 (including local version suffix) except evaluation-only context;
existing serving startup explicitly denies evaluation-only mode. Other
versions are not certified by this guard. Test fixtures are synthetic, no
OCI build or actual apt execution was performed in this local environment.

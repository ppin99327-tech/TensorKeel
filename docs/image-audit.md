# Image supply-chain acceptance

The target is the CPU PostgreSQL control-plane image, with or without S3 support. It is not a CUDA/PyTorch/vLLM or NVIDIA driver image. The scanner binaries are versioned and SHA-256 pinned to their official release asset digests: [Syft 1.58.0](https://github.com/anchore/syft/releases/tag/v1.58.0) and [Grype 0.124.0](https://github.com/anchore/grype/releases/tag/v0.124.0). Grype fetches the public vulnerability database and scans locally in the isolated runner. No candidate image or SBOM is sent to a scanner service. The scanner database has a freshness check.

The Dockerfile HA build defaults to exact Linux/amd64 CPython 3.12 wheel locks for glibc or Alpine musl, built with `--require-hashes --only-binary=:all:`. `WITH_S3=1` selects the complete lock including both database and object-storage dependencies. The build also pins pip 26.3.1. Other architectures/CPython versions require a fresh platform lock and validation; the explicit `DEPENDENCY_MODE=unlocked-development` escape hatch is for development only, not review or release. Base image, pip and OS packages are separate supply-chain inputs; pin the base digest and scan every new image. These locks alone do not guarantee bit-identical image builds.

## Reproduce in a disposable, isolated environment

```sh
export RUNNER_TEMP="$(mktemp -d)"
bash ci_image_audit.sh
```

The candidate script builds four disposable local images (two Debian variants and two experimental Alpine variants) and runs `pip check`, Syft CycloneDX and native JSON, then Grype from exact native SBOM. It prints SHA-256, package counts, declared licenses, all matches with fix versions, and a fail-closed severity indicator; it does not assert commercial eligibility. The script cleans up those four local tags and its temporary output. Use only on a disposable runner; it removes those tags on exit. A private test log contains chunked compressed raw CycloneDX for independent checksum verification. No registry publication. The Docker local image config digest reported by the lab is not a registry manifest digest required by the commercial gate.

## Legal scope

The actual wheel metadata inventory reports LGPL-3.0-only for psycopg and psycopg-binary. This is a review obligation, not an automatic prohibition on commercial use. The binary package bundles C libraries, which also require their own inventory and license/vulnerability review; do not assume patching the Debian OS upgrades them. Preserve license/notice files, evaluate distribution and replacement/relinking obligations with counsel, and consider separating customer-managed runtime installation if appropriate. See [Psycopg installation](https://www.psycopg.org/psycopg3/docs/basic/install.html) and [project license](https://github.com/psycopg/psycopg). An SBOM's reported declarations are leads for review, not a substitute for license text or formal FTO. No reviewed commercial signature or legal license is fabricated. Actual proprietary GPU engine, container, model weights, driver, Kubernetes operator, database and deployment-domain licenses are independently outstanding.

A scan is a dated view of known advisories, not proof of absence of vulnerabilities, malicious code, or patents. Critical/high/unknown (including unrecognized severity) matches block an engineering release. A valid native SBOM must bind to the actual local image config ID and include every installed Python package, OS artifacts and a pinned scanner identity; the advisory DB must be valid and no older than 72 hours. Ignored matches are forbidden. Run `GF_IMAGE_AUDIT_STRICT=1 bash ci_image_audit.sh` to make the threshold a nonzero CI result after recording all selected reports. The optional `GF_IMAGE_AUDIT_VARIANTS='ha s3'` selects only those exact reviewed development variants. Report-only compatibility runs intentionally keep exit status separate from release approval. SQLite-based development images remain distinct from the PostgreSQL-only CPU candidate; do not assert release clearance for any previously blocked image without a fresh clean scan. Medium and low findings remain tracked. Actual commercial release still requires immutable registry digests, signed SBOM review, approved runtime images, legal reviews, and physical acceptance.

### Bounded private-run acceptance (current source)

Primary CPU gate (two PostgreSQL-only images, both with actual PG 17 and 18 runtime tests):
```sh
export RUNNER_TEMP="$(mktemp -d)"
GF_IMAGE_AUDIT_STRICT=1 bash ci_pg_only_runtime.sh
```
A private standard Linux/amd64 CPU runner with local Docker, allowed public package/scanner pulls, and 15-minute job timeout is recommended. No image registry push, external scan API, GPU allocation, or model download occurs. Estimate 5–15 runner minutes depending on cold caches/network; the timeout is a hard bound, not a completion guarantee. The optional development variants add scans and runner time; given a limited included quota, qualify PG-only first. See [manual private workflow example](private-image-audit.example.yml) (not installed or triggered automatically).

The current audit logs emit bounded compressed chunks of **all three raw** CycloneDX, native Syft and Grype JSON, each tied to its recorded SHA-256. After obtaining the authorized private job log, recover and verify locally:
```sh
python3 verify_scan_evidence.py --recover-log /private/verification.log \
  --root /private/new-image-evidence --stem current
```
The destination must be new. Missing/duplicate chunks, incomplete gates, checksum mismatch or wrong image ID fail verification. The report distinguishes complete evidence from engineering clearance; historical CDX-only evidence remains historical. Keep private artifacts private; no external upload is necessary.

## Baseline finding and response

The 0.25 dependency-resolution baseline was actually scanned on the private CI runner . Each Debian image returned 239 advisory-to-component matches, including 2 Critical and 65 High. Those 67 matches were all Debian package findings: 63 High marked "wont-fix", 2 High and 2 Critical "not-fixed" in the scan database. The two Critical findings were Perl source package issues [CVE-2026-151128](https://security-tracker.debian.org/tracker/CVE-2026-151128) and [CVE-2026-151129](https://security-tracker.debian.org/tracker/CVE-2026-151129), trixie package 5.40.1-6+deb13u1 still listed vulnerable on the actual audit date. The report does not establish reachability in TensorKeel's Python request path. Do not suppress or equate the number of matches with the number of unique CVEs. The old pip 25.0.1 had 6 matched advisory records (five Medium, one Low); candidate pins and verifies pip 26.3.1. Remaining Python 3.12 findings need upstream-supported fixes or a separately tested Python-version upgrade.

Baseline raw CycloneDX is recovered from the private runner log and independently SHA-256 checked. It includes file records (2667/2686 in the two baseline images) in addition to packages; no-license file records are not equivalent to missing package-license declarations. The baseline inventory contained 98/105 Syft packages plus one OS root component. The actual commercial gate requires a separate signed image-binding and license review; the raw unsigned scan is not an input that can itself authorize release.

## Candidate comparison

Earlier isolated verification built four actual locked CPU images. All four passed runtime imports, pip check and CPU reference job/idempotency; the S3 variants imported boto3. Each Debian variant now returned 233 matches (2 Critical, 65 High, 98 Medium, 13 Low, 55 Negligible); pip's previous six matched findings disappeared. Each experimental Alpine variant returned 43 matches (1 Critical, 12 High, 26 Medium, 2 Low, 2 Negligible) with 38 APK entries, versus 87 Debian entries. Critical/High matches were 67 versus 13 (80.6% fewer, not an assurance of safety or a comparable vulnerability reachability test). The Alpine critical KRB5 package issue and 10 High match records have listed fix versions; 2 High SQLite matches lack a listed fix. They are not yet remediated. Alpine lacks the openssl CLI used by the release-signature verification path, and has not run real PostgreSQL integration. It is not a replacement for the default Debian route until these gaps are closed. The local full locked glibc Python environment passed 154 real-PG tests. All six raw CycloneDX outputs were recovered and SHA-256 verified. Full Grype raw JSON was not retained; all match rows and raw Grype output digests were retained. No claim that scanner findings demonstrate reachability.

### CUDA Worker operating-system remediation (candidate, not qualified)

A complete private CPU-runner scan of the prior Debian 13 CUDA Worker candidate
found two Critical and 65 High matches (no ignored findings), originating in
Debian OS packages including Perl, SQLite, OpenSSL, libc and util-linux. No
fixed Debian package was reported for these blocking matches. The prior image
is blocked, not released. The new CUDA lane uses the independently checked
Ubuntu 24.04 linux/amd64 manifest and config digest, signed Ubuntu archive
snapshot 20261226T000000Z and the existing SHA256-pinned Python/CUDA wheel set.
The legacy Python Docker image is used only as a preloaded certificate bundle
source (no Debian binaries or packages enter the final image); the final
certificate store is rebuilt by Ubuntu's ca-certificates package. Only signed
OS bootstrap steps need network access and explicit operator opt-in; Python
wheel install, CPU probe, and scanner remain restricted. Development legacy
images are not promoted. The exact native Ubuntu package inventory is retained
with the full SBOM and vulnerability matches, including all unresolved findings.
Passing this repaired lane still requires actual image build, nonroot probe and
zero Critical/High/Unknown on fresh strict scan. It is not GPU, publication or
legal acceptance.

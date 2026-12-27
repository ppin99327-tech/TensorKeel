# Alpine v3.25 patch and compatibility acceptance

The 0.26 Alpine experimental image contained Critical/High matches on krb5-libs, busybox-related packages and sqlite-libs. The actual official [v3.25 main x86_64 index](https://dl-cdn.alpinelinux.org/alpine/v3.25/main/x86_64/APKINDEX.tar.gz) on the audit date contained these versions:

- busybox, busybox-binsh, ssl_client = 1.38.0-r13
- krb5-libs = 1.22.5-r0
- sqlite-libs = 3.54.1-r1
- openssl, libssl3, libcrypto3 = 3.5.10-r0

The Dockerfile enforces exact versions with Alpine default signed repository checks (no untrusted bypass). It rejects unreviewed Alpine branch changes in locked mode. The official base image digest is fixed for linux/amd64; the prior CPython 3.12 wheel hashes remain fixed. The APK index observation and individual metadata entries are retained. This does not prove byte-identical image rebuilds or indefinite package availability: APK versions may move, and a new index/lock/scan is needed if unavailable.

The test runner builds HA and optional S3 variants, verifies the package graph with Syft and Grype using downloaded current vulnerability DB, confirms OpenSSL CLI and actual CPU job/receipt. Real PG17 and PG18 containers are separate disposable instances on an internal Docker network, tests use temporary credentials and isolated schemas, and the test images and DBs are cleaned up. The target signed-review fixture uses ephemeral test keys and checks tamper rejection; it is not a valid commercial signature or reviewer approval.

Residual SQLite reports may be related to FTS5, including [CVE-2026-154739](https://security-tracker.debian.org/tracker/CVE-2026-154739) and [CVE-2026-154740](https://security-tracker.debian.org/tracker/CVE-2026-154740). Our source does not implement FTS5 queries or expose tenant-supplied raw SQL; this reduces some exposure but is not proof of non-exploitability and untrusted database-file import is a separate concern. Treat DB snapshots as trusted operator-only artifacts, not arbitrary tenant uploads. The scanner's reported high/critical/unknown findings remain release blockers regardless of this observation. Actual independent physical-node CNPG, real GPU/Worker image, signed release/FTO and model rights are separate.

The first real private runner pass, verification run, confirms both patched images build and scan, the exact package versions are installed, OpenSSL CLI is available, CPU results and idempotency pass, and real PG17 tests found no application errors except one fixture missing its read-only cluster.example.json mount. The fixture was fixed by adding that specific mount; a second runner execution is required for complete PG17 and PG18 acceptance. No scanner exceptions were configured.

## Final actual results

A subsequent isolated verification passed on the same pinned base/locks. Both variants again had 29 matches: zero Critical, two High (the same two SQLite FTS5 CVEs, no listed fix), 23 Medium, two Low, two Negligible. No ignore/suppression. The patched S3-capable image then passed 28/28 zero-skip tests against each of real PG 17.12 and 18.4 (56 total), including the real transaction, idempotency, HTTP summary, connection invalidation and signed review/tamper scenarios. This is a single-runner network fixture, not multi-host or multi-AZ HA and not actual S3 connectivity. The first missing fixture mount is corrected. Local complete suite: 159 passing with real PG17.12 on glibc. The exact raw SBOM SHA-256s and match counts are extracted and checked by verify_scan_evidence.py. Keep severity release gate blocked pending the remaining SQLite issues; no commercial or actual GPU approval.

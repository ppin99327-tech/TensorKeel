# Source release procedure (maintainer)

A source candidate is different from a signed GPU runtime release or a production
certification. This workflow prepares a local source-only ZIP, without publishing
it, signing it, uploading anything, or creating a repository.

## Reproduce the exact source ZIP

Review every change to `source-release-files.txt`; it is a positive inventory
and must be sorted, unique and complete. Build from a clean checkout. No runtime
wheels, model weights, generated logs, credentials, customer data, or raw lab
identifiers belong in the source distribution.

```sh
python3 package_source.py --version 1.0.0-rc2 --output ../tensorkeel-1.0.0-rc2-a.zip
python3 package_source.py --version 1.0.0-rc2 --output ../tensorkeel-1.0.0-rc2-b.zip
cmp ../tensorkeel-1.0.0-rc2-a.zip ../tensorkeel-1.0.0-rc2-b.zip
python3 verify_release.py ../tensorkeel-1.0.0-rc2-a.zip
python3 verify_release.py ../tensorkeel-1.0.0-rc2-a.zip --confirm-execute-trusted-release
```

The packer uses a stable path order, fixed timestamp and file mode, and
uncompressed ZIP records to avoid compressor-version variability. The manifest
covers every source file except itself. New, missing, unsafe or symlinked source
paths, non-text artifacts, and several high-confidence secret shapes fail closed.
The scan is deliberately limited: it is **not** a comprehensive secret detector,
license analysis, signed provenance or runtime vulnerability scan.

The verifier bounds archive entries and sizes, rejects duplicate/case-colliding
paths, path traversal, file/directory conflicts, special files and ambiguous
manifests. Optional execution is for a trusted reviewed archive only; the
verification and extraction bind to one byte snapshot. Run `make smoke` from a
new directory for the full local suite. No untrusted ZIP code should be executed
just because checksums match.

## Publication gate

| Gate | Evidence required |
|---|---|
| Source identity | Reviewed commit, exact inventory, reproducible ZIP hash; source CI results for the same commit |
| Runtime | Reviewed exact base/image digests and fresh full-image SBOM/security scan for each supported image |
| Workload | Real GPU results with model/revision, hardware+driver, prompt mix, P50/P95, throughput, memory/queue metrics and correctness |
| Capacity and recovery | Real GPU topology/placement, independent failure domains, actual storage/restore exercise; measured RTO/RPO, not synthetic claims |
| Security | Scoped identity, network policies, security reporting contact, dependency and secret alerts, protected default branch |
| Rights | Maintainer approval, source ownership/NOTICE, runtime/model/driver licenses and market-specific FTO |

GitHub can provide immutable releases and signed artifact attestations once the
maintainer configures an approved repository/workflow. These are not generated
by this local packer. See [GitHub artifact attestations](https://docs.github.com/en/actions/concepts/security/artifact-attestations)
and [secure build best practices](https://docs.github.com/en/code-security/tutorials/implement-supply-chain-best-practices/securing-builds).
Keep workflow permissions minimal, pin actions to reviewed commits, and require
CI checks and reviews on the release branch. Enable private vulnerability
reporting before inviting users. Only after explicit publication approval should
a maintainer create a public tag/release. Attach the artifact, its hash and
the matching test/scan scope; avoid presenting historical tests as new results.

For exact-commit hosted CI export verification, raw OCI evidence rechecks, trusted provenance and repository activation, follow [P0 supply-chain and release evidence](supply-chain-release-gate.md).

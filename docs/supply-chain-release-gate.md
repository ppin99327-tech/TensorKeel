# P0 supply-chain and release evidence gate

This is an operator runbook. It neither uploads artifacts nor turns a
private repository public. No current source preview or GPU image is
automatically qualified simply because this document or a script exists.

## One candidate, one exact commit, one complete run

1. Review the final source file inventory and checksums, source ownership
   and third-party notices. Prepare two byte-identical source archives
   using [the source release procedure](source-release.md), then verify
   the original archive and an independently extracted copy. Record
   version, Git commit and SHA-256 of the actual archive.
2. On the approved private repository, run the complete Verification
   workflow against that exact commit. Do not combine green jobs from
   different source commits. Use a full rerun if an attempt is incomplete.
   Require all current matrix jobs, including the three CNPG rounds
   and both engine lanes. Retain the failed attempts, not only the green
   summary.
3. At the CI offline source archive step record the actual archive SHA-256
   from the completed run. Keep the exact same bytes; comparing archives
   locally is not evidence of the hosted run's artifact. A successful
   diagnostic build does not establish zero vulnerability findings.
4. Export the actual successful run and attempt-specific job response
   through GitHub's authenticated API, with read-only access, only when
   authorized. Never retry with a different repository or source.

The following commands are for the maintainer's approved repository, not
a deployment action. Use a directory outside the source tree with
restricted access. `REPO`, `RUN`, `ATTEMPT`, `COMMIT`, `ARCHIVE` and
both independently acquired hashes must refer to the reviewed candidate.

```sh
gh api "repos/$REPO/actions/runs/$RUN/attempts/$ATTEMPT" > run.json
gh api "repos/$REPO/actions/runs/$RUN/attempts/$ATTEMPT/jobs?per_page=100" > jobs.json
python3 release_ci_gate.py ci --archive "$ARCHIVE" \
  --source-sha256 "$APPROVED_ARCHIVE_SHA" \
  --ci-source-sha256 "$HOSTED_ARCHIVE_SHA" \
  --commit "$COMMIT" --repository "$REPO" \
  --run-json run.json --jobs-json jobs.json
```

The verifier checks the archive's covered manifest, both SHA-256 values,
the exact repository, workflow and commit, status, full job matrix and
attempt consistency where GitHub returns the per-job attempt value.
The API endpoint for a specific attempt is essential because the generic
"latest jobs" response can aggregate attempts. If the per-job attempt
is omitted by the API, authenticate the attempt-specific request rather
than silently assuming it. Any workflow matrix changes require an
explicit reviewed update to the verifier's required job set.
The JSON result says **OFFLINE_CI_EXPORT_CONSISTENCY_ONLY**: it cannot
authenticate an arbitrarily supplied JSON file or attest that an archive
was built by CI. It is not a new hosted test, signature, or release
approval. See [GitHub job API](https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run-attempt)
and [run API](https://docs.github.com/en/rest/actions/workflow-runs).

## Re-check raw OCI scan results

For each exact candidate runtime, retain the original private raw
Syft/CycloneDX, Grype, package inventory, DB status and gate JSON.
The bounded evidence-retention helper keeps these files only in a
reviewed runner workspace. Do not distribute the private raw job log
or scan inventory as part of the public source archive.

```sh
python3 release_ci_gate.py scan --root "$PRIVATE_SCAN_EVIDENCE" \
  --variant "$VARIANT" --image-config "$EXACT_LOCAL_CONFIG_DIGEST"
```

The variant form above covers PG-only and other summary/gate producers.
For native reports produced by the CUDA and engine/repair labs (which
retain their own summary and package metadata layouts), use the
explicit corresponding role:

```sh
python3 release_ci_gate.py native-scan --root "$PRIVATE_NATIVE_REPORT" \
  --role cuda-worker --image-config "$EXACT_LOCAL_CONFIG_DIGEST"
# Other reviewed layouts: engine, llama-repair, distributed-repair
```

These use the same strict image and tool binding, expected installed
package inventory, fresh (no more than 72 hours old) vulnerability DB,
actual raw scanner rows and no-filter/no-ignore gate as the build lab.
It requires every raw file, rejects altered gate results and fails on
Critical, High, Unknown, new/invalid severity or ignored matches.
A historical log recovered without DB/package inventory is insufficient
for this fresh check. Rebuild and rescan when stale.

A local OCI config digest is distinct from a registry manifest digest.
Record both only after separately observing the approved registry
artifact and verifying its configuration/layers/architecture bind to
the exact scanned bytes. A zero-blocker local scan does not verify remote
manifest identity or prove that the raw files came from a trusted CI
execution. Keep image scope, commit, signed provenance, SBOM identity,
scan tool/database version, license review and actual hardware test
together; [release image scope](release-image-scope.md) lists exclusions.
The Python environment SBOM is not a full OCI SBOM. Verify the signed
component distribution review with `release_gate.py` and the explicitly
selected auxiliary-image review with `auxiliary_release_gate.py` using
trusted reviewer key identity and complete image SBOMs; these internal
review gates do not establish the scanner provenance or legal/FTO.

## Signature and provenance (not yet generated by the source-only packer)

A ZIP SHA-256 verifies bytes, not publisher authority. After the
maintainer approves repository security and an exact commit, define a
separately reviewed provenance workflow on the protected ref with
pinned action commits, minimum job-specific OIDC and attestation
permissions, and no attestation for unreviewed pull-request code.
Use GitHub artifact attestations only where the account/repository
supports them, or another independently reviewed signing process.
No credential signing key is copied to source, test fixtures, logs or
a machine outside the approved environment.

Verify against independently acquired maintainer/repository/workflow/ref
identity, not values supplied by an untrusted artifact. For an actual
GitHub SLSA provenance attestation on the intended source ZIP:

```sh
gh attestation verify "$ARCHIVE" --repo "$REPO" \
  --signer-workflow "$REPO/.github/workflows/<approved-workflow>.yml" \
  --source-ref "$APPROVED_REF" --source-digest "$COMMIT" \
  --deny-self-hosted-runners --format json > verified-attestation.json
```

The workflow name placeholder is deliberately not runnable until that
workflow exists and is approved. Confirm the actual CLI's documented
flags and validate the subject and expected digest. The signed predicate
is still only one piece of evidence, not a claim of test completion or
legal permission. A detached signature likewise requires a previously
trusted signer public key and a verified signature over exact file bytes.
Never synthesize a release key merely to obtain a green release gate.
See [GitHub artifact attestations](https://docs.github.com/en/actions/concepts/security/artifact-attestations)
and [GitHub CLI attestation verification](https://cli.github.com/manual/gh_attestation_verify).

## Repository security and branch controls (maintainer activation)

Before a public release:

- Confirm private vulnerability reporting is enabled and reachable from
  the repository Security tab, and identify a maintainer who will actually
  receive and triage reports. Define an achievable response process rather
  than inventing a response-time promise.
- Review the supported-version/security policy and remove any customer
  data, secrets or lab identifiers from the prospective public history.
- Enable available Dependabot alerts/security updates, secret scanning,
  push protection and relevant code-scanning checks. Check account and
  repository eligibility without buying a paid service automatically.
- Configure a ruleset/protection for the default and release branches:
  require pull request review, dismissal of stale approval, relevant
  successful status checks (the exact names observed on a clean run),
  no force push/deletion and minimal reviewed bypass roles. Require
  appropriate tag/release creation permissions. Verify the rule is active,
  not just a drafted settings screenshot.
- Keep source preview separate from binary publication, restrict release
  writes to maintainers, and verify the final commit and attachment hashes.
  Approve licensing, privacy and legal/FTO separately. No public push,
  image upload or account mutation is part of the verification script.

See [repository security](https://docs.github.com/en/code-security/getting-started/quickstart-for-securing-your-repository)
and [protected branches](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches).

## Candidate evidence boundary

The historical 0.44.0 R8 source can be reproduced exactly: SHA-256
`290de7197ee41a8b65935124417ba94ad2c0aa5c5fdb7aeee1aa60ecf3de85b6`,
404 manifest files, 3,886,230 archive bytes. This verifies only that earlier
source candidate. Do not use that digest or the earlier 507/507 real-PG/Kube
results as proof for a changed candidate. Separate historical CUDA,
distributed and llama.cpp OCI results with zero Critical/High/Unknown
and ignored findings came from different exact commits; they are
not a unified final CI acceptance. vLLM duplicate dependency metadata
and SGLang upstream vulnerabilities/full OCI space are outstanding
engineering gates until verified on a final exact build. This runbook
does not claim that the final CI, attestations, branch protections,
private reporting, production hardware or legal review has been completed.

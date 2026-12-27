# First public release: maintainer checklist

Use the version of the exact reviewed candidate, explicitly marked **Pre-release /
Technology Preview**. It distributes original source under Apache-2.0 only.
It is not a general CUDA hypervisor, a hard isolation system, a production
SLA, or a patent clearance. Do not publish a GPU runtime image or model
weights based on this source-only verification.

## Release candidate notes (copy into draft release)

**TensorKeel — first source preview**

TensorKeel pools trusted NVIDIA application workloads behind a tenant-scoped
job API, with durable leases/receipts, queue governance, optional logical
application slices and a multilingual operations dashboard.

- Start with `python3 quickstart.py` or explore the real CPU API with
  `python3 quickstart.py --serve`; no GPU needed.
- View the synthetic operations console without provisioning anything.
- See current PostgreSQL, object-storage, logical-recovery, monitoring,
  Kubernetes API/Helm and browser checks in the qualification documents.
- Earlier A100/T4 data remains historical. The frozen R13 implementation has bounded real RTX A6000 one/two-card evidence; see the current release notes.
- Independent CUDA/model slice processes, actual current GPU Pods, physical
  multi-GPU capacity, full-image scans and production recovery are **not**
  current certification. Software slice allocation is experimental.

We welcome scoped, reproducible feedback on trusted application integration,
installation, operational controls and hardware qualification. Report security
issues privately via the repository's enabled Security reporting channel.

## Latest reference evidence

Use the [1.0.0-rc2 technical preview release notes](rc2-release-notes.md) for the exact R13 local and physical one/two-card acceptance. This supersedes earlier GPU references for the current implementation only; no actual multi-host deployment, production certification, hard isolation, current final OCI or legal clearance is implied.

## Separately scoped source evaluation preview

The original full release/enterprise promotion gates below remain strict and
are not passed by this technical preview. A maintainer may explicitly authorize
the individual, source-only evaluation scope after reviewing exact source and
ownership, notices, disclosure of unresolved dependencies/FTO, and public
reporting/visibility settings. Do not label it a production or commercial
qualification or claim the signed source-rights gate passed. Document the
actual approval and retained evidence privately; formal independent rights
and market-specific FTO review remain open for commercial/full release.
In this separate public repository, Actions must remain disabled until safe
public CI is separately reviewed: the original workflow includes private
image evaluation and raw artifact retention. Only the local CPU quickstart,
synthetic console and reviewed source evaluation are offered; all OCI images,
model execution/deployment and production use are out of this preview scope.
Do not publish original private CI histories or artifacts.

## Full source/enterprise gates (before full release)

1. Review source ownership, NOTICE, third-party terms, vulnerability disclosure
   channels, and any market-specific FTO requirements; obtain explicit
   maintainer publication approval.
2. Generate the exact source ZIP twice, compare bytes, and independently
   verify the trusted package. See [release procedure](source-release.md).
   Then verify the signed exact-source rights evidence using the
   [source rights gate](source-rights-review.md); the template cannot pass.
   An internal attestation is not legal clearance or permission to publish.
3. In a new private/approved checkout (not the historical lab workspace),
   stage only reviewed files. Run `python3 repository_check.py` to compare
   the tracked/staged inventory and working tree with the reviewed manifest.
   It refuses extra/missing files, unresolved merges, modified content and
   high-confidence embedded credential shapes. It does not contact a remote,
   push, detect every secret or provide legal clearance.
4. Use current test/scan evidence for the exact candidate; run hosted CI on
   the intended commit. Do not infer a green hosted run from local tests.

## Evidence and changelog gate

Keep release notes tied to the exact source and OCI artifact digests;
historical results are helpful context but never validate a new candidate.
For example, the previous 0.42.1 PostgreSQL-only CPU HA/S3 OCI scans
found zero Critical/High/Unknown blocking matches, but the Debian
development pool found 2 Critical and 65 High and is excluded from
release. The later R13 hosted documentation-wrapper CUDA Worker image did build and
pass a current CPU-runner import check and scan with zero blocking matches;
GPU execution and immutable registry verification remain unvalidated.
See [RC2 release notes](rc2-release-notes.md) for exact scope and remaining failures.
Do not distribute the development image or infer full GPU qualification.

For the previous 0.42.2 private hosted run, the first run had failed jobs;
a rerun improved the result but did not produce an all-green run.
Do not use individual successful reruns as a substitute for the full
intended-commit gate or hide unsuccessful attempts. If current evidence
is absent, blocked or still executing, report that state.

Before attaching a draft to the final commit, confirm:

- [ ] Candidate version/tag and reproducible source SHA-256 match each
  other, with a complete independent re-extraction check; no private lab
  configuration, source tokens, original sensitive logs or model weights.
- [ ] Changelog identifies feature scope, fixes, changed dependencies,
  compatibility/migrations, outstanding limitations and exact evidence.
- [ ] Local reference, unit/integration, UI/localization and API-contract
  checks are recorded with real outcomes and explicit skips.
- [ ] Exact intended private CI commit tested; all blocking checks passed;
  evidence labels actual services/containers/hardware versus fixtures.
- [ ] PG-only CPU OCI candidates (if offered separately) have immutable
  digests, complete SBOM and current scan evidence. No development or GPU
  artifacts smuggled into the source-only offer.
- [ ] Install, upgrade, rollback, recovery and reproducibility commands
  are reviewed for their declared scope. Document untested physical failure
  domains, external infrastructure and remaining deployment dependencies.
- [ ] Independent distribution/third-party license review and appropriate
  patent/FTO review; Apache-2.0 applies to the original source and is not
  blanket permission for proprietary drivers, runtimes or model weights.
- [ ] Maintainer publication approval and private handling route for
  vulnerability reports; no public push until approved.

## GitHub repository settings (verify actual maintainer actions)

- [ ] **Security reporting:** enable private vulnerability reporting (or verify a private
  security contact); designate primary/backup triage owners, confirm access to the
  private route, agree a response/disclosure process and document the actual route
  in SECURITY.md. In a public repository, an administrator uses Settings,
  Advanced Security, Private vulnerability reporting, Enable; verify the
  Report a vulnerability button in Security and quality / Advisories and
  owner notification preferences. A read-only check is
  `gh api repos/OWNER/REPO/private-vulnerability-reporting`, expecting
  `enabled: true`. A private repository may not expose this feature.
  See [official activation instructions](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/configure-vulnerability-reporting/configure-for-a-repository).
  Do not send a fake vulnerability report or invent a contact.
- [ ] **Community reporting:** designate the owner of conduct/moderation concerns,
  verify a private reporting contact/form, record who can review and how conflicts
  are handled, and document the actual route in CODE_OF_CONDUCT.md. GitHub's
  Reported content feature is for public organization-owned repositories, not
  a guaranteed personal-repository maintainer inbox. GitHub Support abuse reports
  are a platform fallback, not a substitute for a verified project contact.
  Do not send conduct concerns through the security vulnerability route.
  See [reporting abuse](https://docs.github.com/en/communities/maintaining-your-safety-on-github/reporting-abuse-or-spam)
  and [organization reporting settings](https://docs.github.com/en/communities/moderating-comments-and-conversations/managing-how-contributors-report-abuse-in-your-organizations-repository).
- [ ] **Release wording:** only after each reporting route has actually been enabled/verified, describe
  that route. For full release the exact-source signed rights and intended-commit
  CI requirements remain separate and not passed by the source evaluation preview. Preserve
  technical-preview/source-only status, non-production limitations and OCI exclusions.
- Enable secret scanning/push protection, Dependabot alerts, and suitable code
  scanning. Protect the main branch with appropriate review and passing checks.
- Review repository name/description, license detection and topics. Suggested
  topics: `gpu`, `kubernetes`, `nvidia`, `resource-scheduling`,
  `multi-tenant`, `inference`, `observability`. Do not call this hard vGPU.
- Create a draft release for the approved commit, attach the exact
  reviewed source archive and SHA-256, label it pre-release, and consider
  immutable releases after verifying the attachments. Do not attach a lab
  ZIP, token, private logs or an unreviewed container/image.
- GitHub docs: [repository best practices](https://docs.github.com/en/repositories/creating-and-managing-repositories/best-practices-for-repositories),
  [secure a repository](https://docs.github.com/en/code-security/getting-started/quickstart-for-securing-your-repository),
  [immutable release behavior](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases).

## Production promotion gate

A source preview and production release are different milestones. Do not
claim production support until real current OCI build/SBOM/scan, actual
Pod/CNI/CNPG/UDS execution, physical NVIDIA model and slice acceptance,
multi-fault independent recovery and workload-specific SLO tests pass,
with reviewed runtime/model licenses and appropriate FTO review.

Use the [P0 supply-chain and release evidence gate](supply-chain-release-gate.md) to verify exact-commit CI coverage, fresh raw image evidence, provenance and repository protections; none of these steps is implied by a local source archive.

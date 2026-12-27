# Security policy

TensorKeel 1.0.0-rc2 is a source-only technical preview, not a supported
production release. Do not place customer data or untrusted workloads in
the disposable labs.

## Reporting a vulnerability privately

**Reporting-channel activation is a release prerequisite.** Before public
launch, the repository owner must enable GitHub private vulnerability
reporting and verify that a designated maintainer can receive reports,
or publish a verified private security contact. This candidate does not
yet establish either channel.

Once the channel is active, submit vulnerabilities privately through the
repository's Security tab (or the verified contact published by the
maintainer). Include the affected version, observed impact and a minimal
synthetic reproduction. Do not open public issues with exploit details,
credentials, customer records, private model weights or personal data.

Non-security defects can use the normal issue tracker after launch.
Do not send security-sensitive material through a public issue or discussion.
If no private channel is available, do not disclose vulnerability details
publicly; the missing reporting channel must be resolved before launch.

## Triage and supported releases

Before publication, the owner should designate a primary triage maintainer
and backup, agree how to acknowledge reports, validate and prioritize impact,
coordinate fixes and disclosure, and communicate supported versions. No
response-time commitment, production support SLA or enforcement channel is
claimed until the owner approves and can operate it.

The current preview is the review target. Rebuild and scan the exact runtime
images and dependencies before deployment; a dated scanner result is not a
guarantee of security. The development SQLite image is not an approved
network-facing production runtime. Source publication, signed provenance,
third-party rights and market-specific FTO review remain separate gates.

See [release readiness](docs/readiness.md), [publication checklist](docs/first-public-release.md)
and [strict network configuration](docs/strict-network.md).

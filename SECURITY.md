# Security policy

TensorKeel 1.0.0-rc2 is a source-only technical preview, not a supported
production release. Do not place customer data or untrusted workloads in
the disposable labs.

## Reporting a vulnerability privately

GitHub private vulnerability reporting is enabled for the public TensorKeel
source preview. To contact the repository owner privately, open
[Security and quality / Advisories](https://github.com/ppin99327-tech/TensorKeel/security/advisories)
and select **Report a vulnerability**. Include the affected version,
observed impact and a minimal synthetic reproduction. Do not open public
issues with exploit details, credentials, customer records, private
model weights or personal data.

Non-security defects can use the normal issue tracker.
If the private reporting button is unavailable, do not disclose details
publicly; ask for a working private security contact without revealing
the vulnerability.

## Triage and supported releases

For full release, the owner should designate a primary triage maintainer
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

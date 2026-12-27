# Non-GPU external identity and private Unix transport acceptance

These labs exercise two real local integration boundaries without GPU, vLLM,
model weights, external account signup, or user credentials. Neither claims
production SSO, hard GPU isolation, real vLLM execution or commercial approval.

## Actual private Unix-domain HTTP transport (Ubuntu / POSIX)

Run on an Ubuntu runner with AF_UNIX socket creation permitted:

```sh
python3 ci_uds_lab.py --confirm-disposable-fixture
```

The mandatory socket capability check fails the lab when AF_UNIX is unavailable;
there is no TCP downgrade. The two independent mock engines use private
Unix-domain sockets, exercise the same `UnixHTTP` code path used by real model
engines, and verify correct per-model requests, distinct process ownership,
crash isolation, restart, idle reclaim, lock-protected active slice and socket
cleanup. The fixture explicitly bypasses GPU/model startup and is not vLLM.

## Real external provider: self-hosted Keycloak

Requires JDK 21, OpenSSL, Python 3.12+, no Docker, and local loopback HTTPS.
The pinned public [Keycloak 26.8.4 release](https://github.com/keycloak/keycloak/releases/tag/26.8.4)
artifact SHA-256 below is from the official release asset metadata. Download
and verify by the CI/operator (not by the lab itself):

```sh
curl --fail --location --output keycloak-26.8.4.tar.gz \
  https://github.com/keycloak/keycloak/releases/download/26.8.4/keycloak-26.8.4.tar.gz
printf '%s  %s\n' 2668ac3b86df262d3ee1356ab90610606d2648ef7f0cce7b718d62be52e9f9cd keycloak-26.8.4.tar.gz | sha256sum -c -
python3 ci_identity_lab.py --archive keycloak-26.8.4.tar.gz --confirm-disposable-local-idp
```

The lab verifies archive hash again, extracts it into a private temporary
location, starts Keycloak on a loopback HTTPS listener with an ephemeral TLS
certificate, imports a disposable realm and randomly generated synthetic users
and client secrets. It uses a local development provider, which is **not** an
example production Keycloak deployment. Direct access grants are used only for
noninteractive disposable token acquisition in this test; production user login
must use an approved authorization-code + PKCE client and appropriate MFA.

Actual acceptance checks include provider OIDC discovery and RFC 7662 token
introspection over TLS, explicit subject/tenant roles, cross-organization
resource denial, wrong audience, separate static/OAuth authentication modes,
viewer/operator authorization and pseudonymous durable mutation auditing,
revocation, refusal of an untrusted IdP certificate, and no raw secrets in audit.
No long-lived token, IdP administrative credential, realm export, or raw user
secret is emitted. The returned JSON is only a scoped lab result. A nonzero
exit or timeout means the gate did not pass and must not be reported as green.
Production IdP high availability, browser SSO and MFA remain outside this lab.

Keycloak 26.6.2+ also requires the authenticated introspection client's ID to
be present in the token audience ([official migration guide](https://www.keycloak.org/docs/26.8.3/upgrading/)).
The fixture maps both `lab-api` (introspection client) and `fabric-api` (application
resource audience) into its access token. It deliberately does not enable the
deprecated compatibility switch. The GPU Fabric gateway independently still
validates its own configured application audience.

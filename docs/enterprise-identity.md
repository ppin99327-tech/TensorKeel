# Optional enterprise identity: OAuth 2.0 introspection

This is an **API access-token integration**, not a bundled identity provider or an interactive OIDC login page. Integrate an enterprise IdP or an OIDC-aware client that can obtain API access tokens through its supported login flow. The gateway uses [RFC 7662 token introspection](https://www.rfc-editor.org/rfc/rfc7662), and delegates token validation, signing keys, rotation, revocation and authentication/MFA to that provider. It never decodes an unverified JWT or trusts caller-supplied user, role or group headers. See the separate [self-hosted Keycloak acceptance lab](identity-uds-acceptance.md); a successful disposable integration lab does not certify the operator’s real production IdP.

Add `enterprise_identity` to the existing cluster configuration (example only, not valid production identities):

```json
{
  "enterprise_identity": {
    "issuer": "https://idp.example.invalid/realm/enterprise",
    "audience": "gpu-fabric-api",
    "introspection_url": "https://idp.example.invalid/realm/enterprise/introspect",
    "client_id": "gpu-fabric-gateway",
    "client_secret_env": "FABRIC_IDP_SECRET",
    "timeout_seconds": 2,
    "max_inflight": 8,
    "principals": {
      "immutable-subject-1": {"role":"read", "tenant":"research", "organization":"example-org"},
      "immutable-subject-2": {"role":"full", "tenant":"research", "organization":"example-org"},
      "immutable-ops-subject": {"role":"operator"},
      "immutable-auditor-subject": {"role":"viewer"}
    }
  }
}
```

The secret is injected as an environment variable through the operator's approved secret manager, never stored in the config. Tenant bindings must name the actual configured tenant and exactly match its nonempty organization. Configure `ca_file` only when a reviewed private root CA is required. IdP endpoint must be fixed HTTPS, with ordinary DNS and TLS server authentication; redirects and caller-specified destinations are unsupported. A network-facing Hub with this feature enabled requires its own TLS; loopback HTTP is allowed for local tests only. Limit egress to the fixed IdP; configure provider availability/rate limits and timeouts. Set `max_inflight` to bound outstanding network calls; direct HTTPS uses socket timeout and a 16 KiB response limit (not an absolute wall-clock deadline). A malicious or stalled IdP can still reduce identity availability, but cannot authorize a principal via a failed introspection result.

Clients that intentionally want external OAuth access send both `Authorization: Bearer <access token>` and `X-GPU-Fabric-Identity: oauth2`. The second header selects the authentication mechanism, not a role. Without it the gateway uses existing local service credentials and **does not send unknown local tokens to the IdP**. External auth never falls back to local credentials. Do not configure a client/proxy to add this header indiscriminately to legacy service requests. Keep worker/observer/metrics/admin local tokens separate; employee user tokens cannot acquire these service roles through SSO. Configuration changes require coordinated restarts; token revocation is checked on each new request, with existing SSE streams bounded to five seconds. No token cache exists. Local credential-file corruption still makes the gateway unready and blocks identity requests. API clients must hold access tokens in memory or approved credential stores, not persist them in console local storage.

The issuer must support authenticated token introspection with `client_secret_basic` and provide `active: true`, exact `iss`, matching `aud`, numeric expiry (`exp`), stable immutable `sub`, optional numeric `nbf`, and optional Bearer `token_type`. Claims missing or invalid are denied; an issuer that omits `iss`, `aud` or `exp` is not supported without a reviewed claim-mapping setup. Use distinct access-token audience, not ID tokens; configure IdP policy to prevent ID/refresh tokens and tokens minted for other applications from being accepted through the introspection endpoint. External group and role claims do not automatically grant privileges. The local allowlist is explicit by issuer+subject.

| Binding | Boundary |
|---|---|
| `read` | Tenant result/usage read, no submit or cancel |
| `submit` | Tenant submission, no result read or cancel |
| `full` | Existing tenant API rights, including cancel on own jobs |
| `viewer` | Cluster-wide administrative read-only views; grant only to trusted staff |
| `operator` | Cluster-wide operational mutations and reads; grant deliberately |

This release does not grant organization-wide administrators or introduce new cross-tenant access: each end-user maps to exactly one tenant within one organization. Existing org budgets and tenant checks remain authoritative. Cluster-wide operator mutations retain the existing durable Hub operational audit with a stable pseudonymous `oidc:<hash>` actor. The gateway also emits structured identity decision logs (accepted, rejected, unavailable, saturated, forbidden) without token, raw introspection payload, subject, tenant or credential values, and exposes `gpu_fabric_identity_decisions_total{outcome=...}` on the pre-existing protected metrics route. Collect logs using the enterprise's approved protected audit sink with rotation/retention, integrity controls and privacy review; gateway decision logs are not a dedicated durable audit database.

Example alerts (per Hub replica or aggregated by cluster as appropriate):

```promql
sum(increase(gpu_fabric_identity_decisions_total{outcome=~"unavailable|busy"}[5m])) > 5
sum(increase(gpu_fabric_identity_decisions_total{outcome=~"claims|inactive|unmapped|forbidden"}[5m])) > 20
```

Thresholds are examples, tune to user traffic. Live IdP conformance, end-to-end client login/UI flow, CA rotation, external audit sink availability, secret rotation and multi-Hub IdP outage drills are required before claiming production SSO. Unit tests use a mock introspection transport and actual HTTP gateway RBAC. The separately invoked Keycloak lab uses a real local provider and synthetic-only ephemeral realm identities; no user credentials or production IdP are used.

## Request credential separation and admission deadline

An active local credential, and any token with the reserved serving-key prefix
`gfsk_` (including expired/revoked keys), are rejected under explicit OAuth mode
before outbound introspection. The existing local credential mode remains
unchanged. Unknown historical local credentials without a reserved prefix cannot
be distinguished from arbitrary opaque external tokens; clients must never add
the OAuth selector indiscriminately.

External-token admission is bounded to the earlier of five seconds after
successful claim validation and the reported access-token expiry. POSTs with a
body that arrives after that window fail with 401 **before mutation or model
dispatch**. Revocable projected credentials and dynamic serving keys are
rechecked after body ingestion. Already admitted nonstream execution may finish
and settle its ledger; SSE remains bounded, with no claim of instant revocation
of an already admitted request. Role-denied model listing is audited as well.

Protected identity audit records contain a bounded outcome and, for mapped
identities, pseudonym and role, not raw token, text, claims, or digest. Metrics
include `credential_conflict` and `expired_admission`; the existing denial spike
alert includes both. Rule unit tests cover actual Prometheus firing and recovery
on synthetic time-series; notification delivery to a customer's receiver
requires separate setup.

The disposable Keycloak lab additionally exercises real authorization-code
login-form/redirect with PKCE S256, one-use code and wrong verifier denial, and
a subsequent authenticated API request. This is a test client using only local
synthetic users, **not** an interactive product login UI, production federation,
browser/MFA or production IdP HA certification.

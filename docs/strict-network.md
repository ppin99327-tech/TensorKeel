# Strict Kubernetes network boundary (0.33)

The strict mode is opt-in for a new or explicitly migrated installation. The
legacy CPU quickstart remains unchanged. Neither network policy nor a
namespace label alone constitutes tenant identity. Authentication and policy
enforcement are independent.

Add the following deployment-only fields to your inventory (replace values
with approved names and labels of real Pods; never commit credentials):

```json
{
  "network_policy": {
    "mode": "strict",
    "clients": [
      {"namespace": "app-clients", "labels": {"app": "trusted-api-client"}},
      {"namespace": "monitoring", "labels": {"app": "prometheus"}}
    ],
    "dns": {"namespace": "kube-system", "labels": {"k8s-app": "kube-dns"}},
    "postgres": [
      {"namespace": "db", "labels": {"cnpg.io/cluster": "gf-postgres"}, "port": 5432}
    ]
  },
  "transport_security": {
    "tls_secret": "gf-hub-tls",
    "worker_ca_secret": "gf-hub-ca",
    "hub_credentials_secret": "gf-hub-auth"
  }
}
```

Use the existing `deploy/helm_values.py` entry point and an explicit
`--pg-secret` for HA. PostgreSQL rules are required exactly when PostgreSQL
is selected. When result storage kind is S3, add a bounded explicit
`"s3": [{"namespace":"object-store","labels":{"app":"storage-gateway"},"port":443}]`
list. The alternative `{"cidr":"192.0.2.10/32","port":443}` is an explicit
single-IP peer, not a wildcard; use a real approved address, not this
documentation address. External service DNAT semantics depend on CNI; verify
actual destination and TLS identity. Local vLLM is loopback within its Worker
Pod; there is **no** arbitrary remote inference endpoint/egress allowance.

## Network permissions

* Hub: inbound TCP 8090 from the enrolled Worker Pods inside the exact pool
  namespace and explicit namespace+Pod client pairs. Outbound only DNS
  TCP/UDP 53 and the configured data endpoints. 
* Worker: inbound denied, outbound only DNS and TCP 8090 to enrolled Hub
  Pods. No access to PostgreSQL, S3, peer Workers or unrelated services.
* The serving namespaces and every approved client/monitoring namespace
  must be administratively controlled. Enforce RBAC/admission preventing
  untrusted users creating/relabeling Pods or NetworkPolicies there.
* Standard Kubernetes policy is additive. Audit any existing broad
  allow policies, host networking, privileged/system Pods and node-local
  exceptions; enforce Pod Security and separate database/storage namespace
  ingress. Use a policy-capable CNI and test with real Pods, not just a
  manifest dry run. This is L3/L4 scope, not L7 request isolation or
  protection against nodes with host privileges. DNS allowlisting by Pod
  does not filter DNS names or prevent DNS tunneling. Use hardened DNS.
* NodeLocal DNS Cache/host-network DNS or custom resolver deployments
  need separate design/verification; do not widen egress indiscriminately.

## TLS and credentials
The Hub mounts existing TLS Secret keys `tls.crt` and `tls.key`; the
Worker mounts only the CA-only Secret key `ca.crt`, not the private key.
The certificate must contain the service DNS SAN
`gf-hub.<pool-namespace>.svc` and any separately used Hub endpoints.
Hub probes use HTTPS liveness/readiness, not a replacement for client
certificate validation. Commercial approval/digest controls remain separate.

A third existing Secret contains one `credentials.json` value: a JSON
object mapping **all configured authentication binding names** to distinct
tokens. Exact bindings, no unknown or duplicate names. Kubernetes mounts
the entire Secret volume without subPath, read-only mode 0440 and fsGroup
1000. The Hub reads validated snapshots; no token env fallback. Worker
tokens are still independent SecretKeyRef environment variables scoped to
their individual key. PG/S3 credentials remain separately handled.

Update only that JSON Secret value through approved secret-management
operations. Kubelet volume propagation is eventual, not simultaneous
across Hubs; confirm every replica has accepted new client/monitor tokens
and denied old ones before declaring rotation complete. Invalid snapshots
fail closed. Never place token values in rendered config or logs. Changing
a Worker token requires a coordinated guarded Worker restart and correct
Hub-side credential transition; do not claim seamless Worker token
rotation. TLS cert/key load at process startup, so certificate rotation
requires planned Hub rolling restart with valid overlapping CA trust and
explicit verification of every replica, followed by Worker trust updates
as needed; dynamic certificate reload is not implemented. Changing rendered
config changes the Hub's policy hash, so existing installations require a
reviewed migration/maintenance plan, not an unchecked live config change.

## Disposable validation
`ci_network_policy.sh` is **only** for disposable GitHub runner validation:
Kind v1.34.3 pinned image, official Calico v3.32.4 SHA-verified manifest,
pinned CNI image digests, isolated fixture namespaces, random fixture
tokens and short-lived TLS, one Hub and two CPU Workers with actual
PostgreSQL. No real GPU or production network is used. The script removes
the Kind cluster. Run only in the approved environment.
References: [Kubernetes NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/);
[Kind networking](https://kind.sigs.k8s.io/docs/user/configuration/);
[Calico manifest](https://github.com/projectcalico/calico/blob/v3.32.4/manifests/calico.yaml).

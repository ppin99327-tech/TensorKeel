# Dedicated model-service lifecycle (NVIDIA-only)

Independent of the static Hub Worker application pool, this planner renders
one dedicated vLLM engine Deployment per replica (0/1 desired replicas), one
private ClusterIP HTTPS Service per replica and a restricted NetworkPolicy.
The reviewed dedicated node pool must not contain existing Hub Workers or
other NVIDIA GPU consumers. Kubernetes whole-card resource requests/limits
are 1, and sharing/MIG node labels must explicitly be none. No MIG/MPS/HAMi,
CUDA hooks, shared Worker tokens, distributed GPU execution, public ingress
or automatic routing activation.

## Reviewed desired-state spec

Use an actually reviewed vLLM engine image (not the existing Hub Worker
entrypoint) with an immutable image digest and review digest; a licensed
model artifact from the installation catalog; a private TLS certificate per
replica with the generated Service DNS SAN; and an independent API token
credential. The model artifact ID must derive from the reviewed manifest and
review digests exactly as the model installation catalog does. The PVC must
expose the immutable catalog root with the artifact-ID/model directory and
artifact-ID/manifest.json, prepopulated and protected from modification by
others. The image must support Python 3 and the fixed version-reviewed vLLM
arguments. The verifier init container independently hashes each exact file
against the approved manifest. No model download or remote model code enabled.

Example schema, with placeholder hashes:

    {
      "schema": "gf-serving-service-v1",
      "name": "private-chat",
      "namespace": "model-serving",
      "context": "operator-approved-context",
      "profile": "chat-model",
      "engine": "vllm",
      "replicas": 1,
      "min_available": 0,
      "image": "registry.example/approved-vllm@sha256:<64 lowercase hex>",
      "image_review_sha256": "<64 lowercase hex>",
      "artifact": {
        "id": "<catalog artifact ID>",
        "manifest_sha256": "<64 lowercase hex>",
        "review_sha256": "<64 lowercase hex>",
        "claim": "reviewed-model-catalog",
        "tokenizer_subpath": ".",
        "kv_bytes_per_token": 65536,
        "max_context": 4096
      },
      "pool": {
        "name": "dedicated-model-pool",
        "review_sha256": "<dedicated pool review digest>"
      },
      "router": {
        "namespace": "private-router",
        "pod_label_key": "app",
        "pod_label_value": "gf-hub"
      },
      "slots": [
        {
          "replica": "r001",
          "node": "compute-node-01",
          "tls_secret": "r001-tls",
          "api_token_secret": "r001-auth",
          "api_token_key": "token"
        }
      ]
    }

The router Pod selector is an explicit operator review, not discovery.
NetworkPolicy permits only its namespace+label peer on TCP 8443 and denies
engine egress. Policies are additive: eliminate broad overlapping policies,
privileged host paths and untrusted namespace admission. The vLLM API-key
feature does not authenticate every endpoint, so never expose the engine
directly to tenants. Review the engine version's
[security guidance](https://docs.vllm.ai/en/stable/usage/security/) and
[serve arguments](https://docs.vllm.ai/en/stable/cli/serve/).
Kubernetes readiness/liveness probes verify engine health only; kubelet
HTTPS health checks do not attest certificate identity. The private router
must separately verify TLS trust chain, DNS SAN, ownership, token, model ID,
health and actual inference results before activation. The GPU resource is
only as trustworthy as the verified device plugin and node configuration.

## Offline desired state, scale, rollback and observe

All of these commands read local files and write JSON on stdout:

    python serving_lifecycle.py render spec.json > manifests.json
    python serving_lifecycle.py plan spec.json > initial-plan.json
    python serving_lifecycle.py init spec.json > state.json
    python serving_lifecycle.py scale state.json 0 --min-available 0 > scaled-state.json
    python serving_lifecycle.py update state.json next-reviewed-spec.json > next-state.json
    python serving_lifecycle.py rollback next-state.json 1 > rollback-state.json
    python serving_lifecycle.py plan next-reviewed-spec.json --previous spec.json > next-plan.json
    python serving_lifecycle.py status spec.json observed-deployments.json --services observed-services.json

The state contains current generation and up to 128 hash-checked revision
records. Preserve it in an operator-owned private change journal with atomic
writes/backups. Digests detect inconsistent records, not a malicious operator
who recomputes the history. Rollback copies a historical desired state into a
new generation rather than deleting audit history; it does not automatically
apply Kubernetes or re-enable old router endpoints. Scale to 0 keeps private
Services and 0-replica Deployments; no arbitrary resource deletion. The fixed
roster spreads first replicas across distinct approved nodes and supports up
to 128 whole-card replicas. Image/model revision updates produce drain-required
replacement waves, with independent Recreate (no surge) per replica. Static
context, namespace, profile, pool identity, router peer and replica roster
are immutable across generations. To change them, separately review a new
service identity; no rename or adoption of unrelated resources.

## Explicit Kubernetes operator operation

Only after authorizing exact trusted context and namespace, dedicated pool
ownership, model/image review, TLS Secrets and router review:

    python serving_lifecycle.py apply initial-plan.json --context operator-approved-context --namespace model-serving --confirm-plan-sha256 REVIEWED_PLAN_DIGEST --confirm-pool-review-sha256 REVIEWED_POOL_DIGEST

This contacts Kubernetes but performs only server-side dry-run after read-only
preflight. It requires reviewed whole-GPU pool label, Ready nodes with
sufficient advertised NVIDIA GPU capacity and explicit non-sharing/MIG labels,
no overlapping static Hub Worker or other GPU Pod, and owned existing
resource identity and reviewed revision templates. Node name must equal its
hostname label. The runner needs read access to nodes and Pods cluster-wide,
and scoped rights to the three target resource types in the service namespace.
No namespace, Secret, PVC, device plugin, node labels, external firewall or
RBAC changes.

Live single-replica wave: additionally pass --execute --wave-replica r001.
Replacing/stopping an active replica needs --confirm-router-drained-plan-sha256
REVIEWED_PLAN_DIGEST after operator verification that the actual router has
stopped choosing it and all in-flight requests have completed. The command
rejects a wave below minimum observed engine-ready count; this is not a router
SLO guarantee. Execute one wave then inspect actual state, independently
check TLS identity and test inference, and approve routing separately.
This is operator attestation, not a signed router drain receipt. Automated
live drains and autoscaling are not implemented. No force conflicts, prune,
delete, arbitrary command or production discovery. The apply is not
transactional; inspect partial changes and reconcile before continuing.
NetworkPolicy is processed before private Service and Deployment. Validate
CNI enforcement separately before activating routing.

## Evidence and remaining acceptance

Seven local regression tests cover 128 individual Deployments and Services,
0/128 scaling, deterministic node spread, immutable history and rollback,
drain/minimum-availability guards, Service and revision ownership, invalid
image/path/secret/fixture inputs, actual fixed model verifier subprocess with
a synthetic file and tamper rejection, CLI rendering, and mocked Kubernetes
dry-run/overlap refusal. No actual engine image, model weights, NVIDIA GPU,
Kubernetes namespace, GPU plugin, TLS router endpoint, load test or remote
cluster deployed or validated in this iteration. A distinct approved engine
image and private staging test remain required; this artifact supplies
orchestration and lifecycle control plane, not completed hardware serving
acceptance.

## Version 0.41 managed dedicated-engine image contract

The new explicit top-level runtime_contract value gf-serving-image-v1
selects the dedicated reviewed engine-image entrypoint instead of the
legacy direct vLLM server command. Engine can now be vllm, sglang or
llama_cpp; non-vLLM requires that explicit contract. In this contract,
artifact.format must be safetensors for vLLM and SGLang, or gguf for
llama.cpp (tokenizer_subpath must be "." for the embedded tokenizer).
The existing safetensors model installation workflow is not a GGUF
converter: llama.cpp must receive a separately operator-reviewed single
model.gguf artifact and license through the packaging artifact checks.
Neither engine nor format is inferred, translated, downloaded or converted.

Both fixed engine run and verify-artifact init invoke python3
/app/serving_image.py, with the reviewed engine, content-addressed
artifact root, manifest/review digests, profile, max context, tokenizer
subpath and KV bytes per token. The operator-reviewed image provides the
internal engine loopback server and private authenticated HTTPS proxy.
The engine API token is mounted as a read-only Secret file
/engine-token/token, never emitted on the command line, in a generated
environment value or in logs. TLS certificate/key stay on their private
read-only Secret mount. The legacy vLLM rendering remains compatible for
existing advisory fixtures only; managed launch should require the new
runtime contract and reviewed image before routing traffic.

Each slot may include cluster_ip, a unique canonical RFC1918 IPv4 or ULA
IPv6 literal, e.g. "10.96.1.20" or "fd00::21". A managed deployment/runtime
requires an explicitly reviewed static cluster_ip on every slot so the
approved private router can pin the exact Service connect_ip while
verifying the generated Service DNS SAN. The Service is rendered as
single-stack ClusterIP with the selected address family; observation and
preflight refuse a changed ClusterIP, additional addresses or address
family. The Kubernetes server must still establish that the supplied IP
is available in its actual Service CIDR. Static IPs are immutable across
the service's version history. Legacy unassigned Services remain
supported as offline/advisory manifests, not managed router activation.

Targeted regression coverage now includes all three engine render paths,
read-only token file mount, run/verify argument parity, GGUF format and
embedded tokenizer refusal, canonical IPv4/IPv6 static address validation,
duplicate/public/loopback/link-local refusal, mismatched actual Service
IP/extra address refusal and immutable slot address history. Nine lifecycle
tests pass locally. No real engine image, GPU or Kubernetes deployment
was executed in this extension.

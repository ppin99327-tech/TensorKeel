# Auxiliary OCI commercial review gate

The Hub/Worker commercial approval does not authorize separately deployed serving and distributed images. This is a **read-only internal reviewer evidence gate**, not a license grant, independent FTO opinion, OCI scan, or switch that enables a commercial runtime. Existing default commercial-mode refusals for separately reviewed preview components remain active.

For each desired role (cuda-worker, vllm-serving, sglang-serving, llama-cpp-serving, distributed-nccl), the authorized reviewer must sign a current-version manifest containing auxiliary_images[role] with an exact immutable image reference, the SHA256 of its full-image CycloneDX SBOM, and non-expired runtime, distribution and patent evidence references. The signed market, signer and review expiry are validated by the existing Compliance module. The full-image SBOM still requires a license for every component or its separately reviewed approval. Real scan evidence, model weight licenses, NVIDIA driver/data-center deployment terms, hardware acceptance and formal legal review remain independent gates.

Example operator invocation (use actual authorized config and evidence, never template placeholders):

    python auxiliary_release_gate.py --config reviewed-config.json --required-role cuda-worker --required-role vllm-serving --sbom cuda-worker=cuda.cdx.json --sbom vllm-serving=vllm.cdx.json

Every explicitly required role must have exact supplied evidence. Review success does not enable runtime or imply commercial legal clearance.

## Parent Hub/Worker commercial review schema v2

`commercial-review.TEMPLATE.json` is not an approval. The parent commercial
manifest now requires `schema: "tensorkeel-commercial-review-v2"`,
`template_only: false`, explicit unique two-letter target market codes, and
`market_fto_reviews` whose keys exactly match `markets`. The product identity,
signed exact image/SBOM requirements, model and device restrictions, and
auxiliary role-specific reviews still apply. Old schema-less or v1 signatures
must be renewed; development mode does not require signed rights evidence.

Each market entry requires exactly `reference` (retained independent review),
`reviewer`, `reviewed_at`, `expires_at` (Unix epoch seconds), and
`decision: "approved"`. Do not manufacture these records. The configured
market's review must already be active and unexpired at startup and during
admission; expiration also disables reviewed feature admission. Existing
leases may still complete safely, not accept new work. Reviews for other
listed markets do not authorize a deployment whose own proof has expired.
This is verification of an internal signed attestation, not an automated
legal/FTO opinion, authorization to distribute, or clearance of the actual
NVIDIA/model software. Actual independent legal verification remains open.
Source-only public release evidence is separate from this runtime gate.

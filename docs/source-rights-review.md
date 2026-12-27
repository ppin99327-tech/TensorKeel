# Source-only publication rights evidence gate

**Current status: blocked on actual maintainer and independent rights reviews.**
This is an internal evidence gate, not an automated legal opinion, patent
clearance, approval to publish, or production certification. It does not send
anything to a remote, run archive code, install software, or distribute images.
The signed Hub/Worker and auxiliary OCI review gates remain separate.

## Scope to review

| Review | Required evidence (keep private) |
|---|---|
| Source ownership | Contributor/origin audit, authority to license original files under Apache-2.0, generated/third-party code provenance |
| Third-party notices | Actual source inventory and notice obligations; exact upstream source licenses, build/dependency obligations and redistributed-file inventory |
| Architecture | Trusted NVIDIA whole-device application owners, logical queue/budget admission only; no HAMi code or technique, MPS, MIG, CUDA interception, hard VRAM isolation claim, model weights or runtime images in source archive |
| Maintainer publication approval | Explicit approval for the exact source ZIP/version and intended public hosting scope |
| Market FTO review | Qualified independent counsel's written scope, relevant claim/family status and claim-by-claim assessment of the exact architecture for each intended jurisdiction |

Do not infer rights from an absence of code strings, from an open-source
license alone, or from not using another project's code. The architecture
review is a signed human attestation, not a claim-matching scanner. In a public
GitHub release, access may be worldwide; a list of markets here is the scoped
review evidence, **not** geoblocking or proof other jurisdictions are cleared.
Counsel must advise on the actual distribution and use scope. The sample
markets in the template are examples, not reviews or a recommendation.

The current implementation owns whole GPUs with trusted applications and
limits work logically; arbitrary untrusted CUDA containers and hard VRAM
partition/isolation are unsupported. 128 logical inventory/simulation slots
are not 128 physical GPUs. Commercial admission, independent CUDA processes,
managed model runtime and dedicated distributed execution have separate
validation requirements. A source-rights decision does not relax vLLM or
SGLang version/security blockers, image SBOM checks, model review or real
hardware acceptance. No models or proprietary NVIDIA runtime binaries are
approved by this gate.

## Operator workflow (local, offline)

1. Build the reviewed archive twice and compare hashes using [source release](source-release.md).
2. Verify the exact archive and complete source inventory. Retain independent
   CI/security evidence separately. Record its SHA-256, version, intended markets,
   and each review's evidence reference, human reviewer, decision and validity
   period (Unix epoch seconds). The reference points to the actual retained
   review, not a fabricated identifier. If still pending, leave it pending.
3. Copy [the template](source-rights-review.example.json) outside the source tree.
   Once all independent approvals are actually obtained, set `template_only`
   false and fill the exact SHA/version and approved market review set. Preserve
   the original records. Keep signed review, private signing key and counsel
   documents outside the source package. Have the authorized reviewer sign the
   exact manifest bytes and obtain the reviewer's public key SHA-256 through an
   independent trusted channel. Do not create a self-signed "approval" merely
   to pass the check.
4. On a trusted checkout run the following, substituting real values and all
   reviewed target markets. This verifies evidence signatures using OpenSSL,
   bounds input sizes, refuses expired/future/pending reviews, extra or missing
   markets, mismatched archive bytes/version, unsupported architecture claims,
   and reuse of a template. It returns nonzero on refusal.

```sh
python3 source_rights_gate.py \
  --archive /private/review/tensorkeel-1.0.0-rc2.zip \
  --version 1.0.0-rc2 \
  --manifest /private/review/review.json \
  --signature /private/review/review.sig \
  --public-key /private/review/reviewer.pem \
  --public-key-sha256 "$TRUSTED_REVIEWER_KEY_SHA256" \
  --market JP --market CN
```

5. A passing response is `internal_review_attestation_verified: true` only;
   `publication_performed`, `legal_clearance_verified`,
   `runtime_distribution_approved` and `production_qualified` remain false.
   It does not attest reviewer competence or authenticity of underlying
   references, perform legal analysis, prove source origin, restrict markets,
   or replace approval for a public action. Every changed archive requires
   a new matching review. Use the full release checklist before any publish.

## Primary references for the actual review

- [Apache License 2.0, §§3–4](https://apache.org/licenses/LICENSE-2.0.html): the contributor patent grant is limited to qualifying claims; distribution requires fulfilled license and notice conditions. It is not a blanket third-party patent grant.
- [NVIDIA CUDA Toolkit EULA](https://docs.nvidia.com/cuda/eula/index.html): inspect exact SDK and redistributable components/version before building and distributing an image.
- [NVIDIA driver license](https://www.nvidia.com/en-us/drivers/nvidia-license/) and [GeForce license](https://www.nvidia.com/en-us/drivers/geforce-license/): the cited GeForce/Titan terms restrict datacenter deployment; review actual driver and customer authorization even on datacenter products.
- [Hugging Face model card metadata](https://huggingface.co/docs/hub/model-cards): metadata is useful for discovery; actual weight, tokenizer, base-model and associated distribution/usage terms must be examined for the exact revision. `model_install.py` retains a reviewed license file hash and metadata; a match proves byte identity, not permission.
- [WIPO patent FAQ](https://www.wipo.int/en/web/patents/faq_patents/), [JPO J-PlatPat](https://www.jpo.go.jp/e/support/j_platpat/patent_search.html), [CNIPA search guidance](https://www.cnipa.gov.cn/jact/front/mailpubdetail.do?sysid=12&transactId=494044): starting points for jurisdiction-specific patent claim and legal status review. Search results alone are not a FTO opinion.

References reviewed on 2026-12-27 UTC; verify the applicable versions and
legal status at decision time. These references do not establish a particular
patent's infringement, scope, validity or expiration. No legal opinion has
been obtained and publication remains unapproved.

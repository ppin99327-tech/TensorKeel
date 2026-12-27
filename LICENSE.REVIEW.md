# Source license: Apache-2.0
The project owner selected Apache-2.0 on 2026-12-27. See LICENSE. The scope is original GPU Fabric source only, not third-party software, models, CUDA, drivers, artifacts or patent rights beyond those granted by the license.
The source remains private pending release approval and outstanding third-party license, security, hardware and freedom-to-operate reviews. This choice does not authorize publication, production deployment or commercial certification.

0.42.1 changes the signed commercial product identity so a 0.33 review cannot authorize the current code. The signed Hub/Worker gate covers only those exact image/SBOM pairs. Dedicated serving, standalone NCCL groups, model installation, node enrollment and experimental slice features are not cleared for commercial production merely by passing that gate. No unreviewed CUDA/driver/model distribution, no claim of patent non-infringement.

0.42.2 requires a new signed release review; the 0.42.1 and earlier product identities are not accepted. CPU binary release candidates are limited to the exact independently scanned PostgreSQL-only family. Development pool and CUDA/serving/distributed OCI artifacts are not preapproved for distribution.

TensorKeel is the current public brand of the same original project; the original GPU Fabric attribution remains.

Candidate source publication requires the separate [signed source-only rights evidence gate](docs/source-rights-review.md) and actual maintainer/counsel review for the exact scope. Its passing fixture tests do not authorize publication, GPU/CPU image distribution, commercial deployment, or imply patent clearance. Current public and commercial rights evidence is outstanding.

# Explicit release image scope (1.0.0-rc2 candidate; preserved 0.44.0 image contracts)
This is a development/source preview and not a commercial approval. CPU binary release candidates are restricted to the PostgreSQL-only Alpine HA/S3 variants, requiring **current exact OCI** full SBOM, fresh scan with zero Critical/High/Unknown blockers, signed distribution/third-party review, deployed database/CNI/SLO acceptance. No actual OCI has been pushed to a public registry.

## Evidence and negative outcomes from 0.42.1
Historical private verification (exact original run and commit retained in the private evidence record):
- Actual PG-only HA and S3 builds, each 0 Critical, 0 High and 0 Unknown blocking matches (11 Medium, 2 Low, 2 Negligible matches per variant); actual PostgreSQL 17/18 tests passed. Previous image IDs do not approve a newer image.
- The Debian pool image was built and scanned: 2 Critical, 65 High blocking matches, including unfixed Debian Perl, SQLite, libssl and other OS advisories. The image is excluded from any formal OCI release. SQLite/HA Debian, generic base images, and CPU quickstart are local development/reference only. The diagnostic workflow still builds/scans and records all findings; its job success means the diagnostic ran, not the image passed.
- CUDA worker OCI build was refused before wheel download because the disposable runner had 34.47 GiB free, below the explicit 35 GiB guard. The next attempt frees further unused SDK space without weakening the check. CUDA/vLLM/SGLang/llama.cpp/distributed GPU images are not eligible for distribution until each exact artifact has a complete scan, reviewed dependency licensing, actual hardware acceptance and independent legal/FTO review.

The source archive includes recipes, not container binaries, proprietary drivers or model weights. The CPU control plane scope does not establish safety of GPU images or multi-card execution. No HCI/GPU hardware or patent noninfringement certification is claimed.

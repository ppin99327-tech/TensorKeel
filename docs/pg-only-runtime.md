# PostgreSQL-only runtime (candidate)
Separate Linux/amd64 CPU image. Original source Apache-2.0; third-party
distribution review, GPU validation, and commercial review remain required.

Build using the exact reviewed Alpine CPython image digest:
```sh
docker build --platform linux/amd64 -f Dockerfile.pg-only \
 --build-arg BASE_IMAGE=python:3.12-alpine@sha256:8c37df459620ab644e3142a181e01740087b8ad1b0fe52b82529949098fb8e10 \
 --build-arg WITH_S3=1 -t gpu-fabric:pg-only .
```
The image is rebuilt from scratch via a cleaned filesystem copy. All non-SQLite
APK packages are pinned to the previously reviewed package closure. SQLite
runtime dependencies and both CPython sqlite interfaces are removed before
copying, rather than merely hiding files in a later layer. Explicit
GPU_FABRIC_PG_ONLY=1 disables the SQLite support code; missing PostgreSQL DSN is
an error rather than silently falling back to a local database. Docker build
and private CI must verify actual package closure, filesystem, final layer
contents, imports, real PostgreSQL HTTP jobs, idempotency after Hub restart,
and complete OCI inventory and vulnerability scan, with no ignored matches. Private actual verification run passed; two CPU variants each 0 Critical/0 High/15 total matches, including 11 Medium. The raw historical logs are not distributed in the source-only preview. This is not a GPU runtime scan.
If any existing or new blocking finding remains, do not claim a pass.

Use the PostgreSQL deployment values and a reviewed PG-only image reference;
each Hub must receive an explicit PostgreSQL DSN. Standalone SQLite mode and
offline SQLite backup/upgrade are not supported by this runtime. The
PostgreSQL logical recovery CLI is a separate operator tool on a trusted
management host; its existing schema reference uses SQLite in memory and
must be audited separately. It is not copied into this network-facing
runtime. The prior SQLite development image is **not** fixed by this change;
monitor official package fixes independently.

Neither this image nor its CPU test certifies a CUDA GPU runtime, independent
physical failover domains, full production distribution rights, or FTO.

Only the PostgreSQL-only HA/S3 family is eligible for CPU OCI release qualification. Never distribute an image merely because it builds; require a fresh exact-image SBOM and strict vulnerability gate. See [release image scope](release-image-scope.md).

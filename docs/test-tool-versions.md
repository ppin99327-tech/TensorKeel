# Reproducible test tooling
These are lab-only external tools, not part of the delivered application or an
approval of their production licenses. Download from official vendors and
verify checksums again before use. Test binaries and data are intentionally
excluded from the source archive.

- S3Proxy 4.3.0 executable jar, SHA-256
  b3142e1af25654ff68c41d2e7b10d6821e099ffa0690c184e1257497f51229f9
  (official GitHub release).
- S3Proxy runtime OpenJDK 21, boto3 1.45.8, botocore 1.45.8.
- PostgreSQL 17.12 official Debian package, psycopg 3.3.11.
- runc v1.6.1 Linux amd64, official asset SHA-256
  6365b6142b042ad76e8bee7e9d2e55713f6ff67e7a764590257fc70b1a63fac8;
  container could not start in current cloud sandbox (no mounted cgroup).
- Previous v0.22 browser and Kubernetes proof used Chromium 156.0.8078.129,
  Helm 3.19.0, real Kubernetes API v1.34.0/v1.36.8 and etcd 3.5.26.
  The included browser screenshots are historical v0.22 evidence.

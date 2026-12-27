# Real S3-compatible storage validation (0.23)

S3 result objects remain immutable application data, not GPU memory or tensor
paging. The adapter now validates a strict HTTPS origin without inline credentials,
path/query/fragment, supports a reviewed private CA bundle, uses path-style custom
endpoints and does not use an ambient HTTP proxy. Each store creates its own
SDK Session: credentials from one default SDK session are not accidentally
reused for a newly configured isolated store. There is no TLS bypass or fallback
to plaintext. For Kubernetes private CA use both:

```json
{
  "kind": "s3",
  "bucket": "operator-reviewed-result-bucket",
  "prefix": "gpu-fabric",
  "endpoint": "https://object-store.example.internal",
  "identity": "approved-logical-store",
  "ca_secret": "object-store-ca-only",
  "ca_file": "/s3-ca/ca.crt",
  "credential_envs": ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"]
}
```

The manifest generator mounts only the public `ca.crt` key in the pre-existing
CA Secret read-only on Hub, not a server private key. Result-store credentials
are injected only into Hub. The operator must configure IAM permissions,
trusted internal routing, rotation, bucket retention, versioning, and replication.
For standard AWS endpoint/certificates omit custom CA. Use the direct endpoint,
not an unreviewed proxy or a URL containing a credential.

## Test services
The SeaweedFS 4.59 test binary was downloaded and checksummed but refused to
start because the execution sandbox blocks Unix-domain sockets. The archived
MinIO community binary URL returned HTTP 410. Neither was used as a production
dependency. The successful local lab used official checksum-verified Apache 2.0
[S3Proxy 4.3.0](https://github.com/gaul/s3proxy/releases/tag/s3proxy-4.3.0),
a real HTTPS S3 API process with filesystem backend, and boto3 1.45.8.
Third-party test binaries, certificates, passwords and temporary data are not
included in the delivered source. All requests were local and synthetic.

The real integration verified:
- TLS (private CA accepted and untrusted CA refused), invalid S3 credential
  refusal, and provider rejection of malformed SHA-256 checksum.
- Eight simultaneous conditional create operations against one unique key:
  one succeeded and seven conflicted. The winning object matched its content.
  This does not establish atomic writes across different provider endpoints.
- Two Hubs shared the S3 result store, duplicate completion idempotent. An
  intentionally stopped S3 server did not commit a successful task; after
  restarting it with the same private storage directory the same lease and
  receipt completed correctly. Previously stored result survived.
- Complete SQLite ledger/object backup verification and guarded restoration
  to a second bucket with same logical identity; wrong result integrity
  rejected after an intentional test-only corruption. Both buckets were on
  one service/computer, not independently replicated sites.
- With actual PostgreSQL 17.12, the 128 synthetic Worker repeated HTTP/CPU
  reference test used the actual S3 store, including a Hub shutdown at a
  lease boundary and persisted object inventory.

## Run your own isolated acceptance
```sh
python3 -m pip install -r requirements-s3.txt
python3 s3_lab.py --s3proxy-jar /path/to/approved/s3proxy \
  --confirm-local-disposable
# Add --real-pg only with GPU_FABRIC_TEST_PG_DSN for a disposable database.
python3 s3_provider_probe.py --bucket disposable-bucket --prefix dedicated-test \
  --endpoint https://reviewed-s3-origin --ca-file /path/ca.crt \
  --confirm-disposable-prefix
```
The lab creates fresh loopback-only TLS credentials and data, runs the server
and removes its temporary files at the end. Provider probe is explicitly
write-capable and leaves one synthetic object in the disposable prefix, no
automatic deletion. Do not execute against customer/production data.

Neither local test claims AWS S3 certification or clustered object-store
consistency, independent NFS/Ceph/RWX durability, cross-region replication,
real GPU execution or legal permission to commercialize.

## Container preflight
Official runc 1.6.1 and a small Debian BusyBox rootfs were obtained; generating
a standard rootless OCI spec succeeded but running it returned
`no cgroup mount found in mountinfo`. The current sandbox provides no cgroup
mount. Do not attempt to weaken it or mount host cgroups. OCI image build,
container process startup, Kubernetes Pod/CNI/device-plugin/actual CNPG
operator remain pending a container-capable authorized environment.
See `oci-runtime-preflight.json`.

## 0.44 TensorKeel regression (2026-12-27)

The entire storage workflow was repeated with checksum-verified S3Proxy
4.3.0, locked boto3/PG dependencies and actual PostgreSQL 17.12. One early
high-load run returned HTTP 400 during the synthetic batch finish phase;
the exact reason was not captured, so it is not classified as a fixed
product defect. A subsequent clean run with bounded error diagnostics
completed 512/512 with 512 persisted S3 objects. The sustained S3 fixture
was then updated to exercise periodic Worker heartbeats throughout the
batch barrier, without lengthening Hub timeout or suppressing failures.
The full repeated test again completed 512/512, 512 idempotent receipts,
512 persisted objects; 28 heartbeat sweeps (maximum 9.78 s), p95 client
latency 42.448 s on the constrained local CPU test host. Gateway loss was
exercised at a lease boundary, with no false successful completion.
This is neither a hardware GPU score nor a storage performance SLA.

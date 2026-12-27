# Reviewed model repository and node cache

TensorKeel's model installation center produces a reviewed, content-addressed
model artifact. The distribution module moves those immutable artifacts between
operator-owned POSIX storage roots: the installed catalog, a shared repository
mount, and a node-local cache. It performs no network fetches or model
execution. It does not replace cluster scheduling, Kubernetes PVC provisioning,
an object store, or the model license/production qualification process.

## Prerequisites and security

- Prepare and install a reviewed immutable model using the
  [model installation documentation](model-install.md). Obtain the 64-character
  artifact ID from that operation. The ID is a SHA-256 of the reviewed model
  manifest and review metadata, not simply the upstream model name.
- Create separate absolute, non-symlink directories with operator-controlled
  ownership and access. A shared filesystem such as a correctly configured
  NFS/SFS mount can serve as the repository; the module does not mount it.
- A shared filesystem **must** provide working cross-client POSIX advisory
  locks, exclusive create, atomic same-directory renames, and durable file
  and directory fsync. Validate these semantics on the actual storage service
  with multiple physical clients and failover before production. If a
  mount does not provide these semantics, do not use it for this repository.
  Never expose the writable repository or cache to tenants. Worker processes
  must get a read-only mount of their approved artifact only. OS permissions
  and deployment policy remain required for tenant/workspace visibility.
- The CLI has no URL, arbitrary path from HTTP inputs, executable scripts,
  remote-code loading, or automatic model downloading. Paths are trusted
  operator configuration, not tenant input. The artifact's review text stays
  with the model; neither hash verification nor possession of reviewed metadata
  proves commercial license/FTO status.

## Operator CLI

Example directories, already created/mounted by the administrator:

```sh
python3 model_distribution.py \
  --source-root /srv/gf-model-store \
  --repository-root /srv/gf-shared-models \
  publish --artifact-id "$APPROVED_ARTIFACT_ID"

# Run on a worker node with the same reviewed repository mounted.
python3 model_distribution.py \
  --repository-root /srv/gf-shared-models \
  --cache-root /srv/gf-node-cache \
  fetch --artifact-id "$APPROVED_ARTIFACT_ID"

# List metadata; verify all bytes explicitly before deployment.
python3 model_distribution.py \
  --repository-root /srv/gf-shared-models \
  --cache-root /srv/gf-node-cache catalog --location cache
python3 model_distribution.py \
  --repository-root /srv/gf-shared-models \
  --cache-root /srv/gf-node-cache verify --location cache \
  --artifact-id "$APPROVED_ARTIFACT_ID"
```

The publisher and cache both use the existing ModelStore package layout:

```
<root>/<artifact_id>/
    manifest.json
    record.json
    review.json
    model/
        config.json
        tokenizer.json
        model.safetensors ...
```

The artifact ID, canonical manifest SHA-256, and review SHA-256 are preserved;
the path-dependent record and inference profile are regenerated for the local
destination. The deployment controller can use the verified destination
`record.inference_profile` paths, with the same immutable SHA and review
binding. This does not activate the service, register a GPU worker, or
automatically change the live model. The CLI's catalog is metadata-only,
returning `verified: false`; explicit verify reads every byte and checks
Safetensors structure, tokenizer, license metadata and path inventory.

## Incremental distribution, interruption and capacity

Publication copies into a same-filesystem private sibling named
`.transfer-<artifact_id>` under the destination writer lock (shared with
ModelStore). Each completed file is independently hash-checked and synced
before being renamed into the private staging tree. An interrupted shard is
recopied; completed files are never assumed correct and are hash-checked
again on resume. Once all bytes are present, the package undergoes full
reviewed model validation, is made read-only, and atomically renamed to the
artifact ID.

A repeat transfer of an already published artifact verifies it and performs
no copy. Incremental updates reuse matching SHA-256 + size files from older
reviewed local artifacts, reading and copying locally rather than over the
shared mount. Source inventory/identity/lengths are checked; only the remote
files required for the destination are read and hashed, so a successful
incremental transfer proves the **destination**, not that every remote
source shard was rehashed. Use `verify --location repository` for a full source
scrub. Reused files are independent copies (no mutable shared hardlinks),
so actual disk usage includes every stored artifact version.

To deliberately pause after a bounded number of new file copies:

```sh
python3 model_distribution.py \
  --repository-root /srv/gf-shared-models \
  --cache-root /srv/gf-node-cache fetch \
  --artifact-id "$APPROVED_ARTIFACT_ID" --max-files 8
```

A result with `complete: false` is private incomplete progress; it does not
appear in the catalog and cannot be deployed. Repeat the same fetch until
`complete: true`. Output includes copied/resumed files, expected total
files, total bytes, bytes copied from source and local reuse bytes.
No automatic retry or partial-file byte-range resume is attempted. If a
terminal, node or transfer process fails, the operator may simply rerun
the same command; corruption, unsafe links, and inconsistent files fail
closed. A process exit after final rename can be reconciled by verifying
or rerunning the identical artifact ID. Do not manually remove a partial
folder while a writer holds the lock.

The operator can set `--max-bytes` (default 2 TiB for model data across the
destination catalog), `--reserve-bytes` (default 64 MiB free disk reserve)
and `--lock-wait` (seconds, default 30, maximum 300). Published and partial
model bytes are accounted under the destination lock; actual free disk
space is checked before and during transfer. Existing ModelStore installs
share the writer lock but do not enforce the distribution command's local
model quota; use a dedicated distribution/cache root and administrator disk
quotas for strict global capacity. Metadata, filesystem backing-store usage,
snapshot overhead and other programs' files are governed by the
underlying storage quota. No automatic eviction or deletion of model
versions: an administrator must stop dependent deployments, confirm
reference counts and separately archive/remove unneeded artifacts.

## Control-plane integration

`ArtifactRepository(configured_root).catalog()` is read-only metadata;
`.verify(artifact_id)` is full verification.
`transfer(source_root, destination_root, artifact_id, max_bytes=...,
reserve_bytes=..., max_files=None, lock_wait=30)` returns progress or
the final verified record, and does not take arbitrary tenant input.
It is a blocking disk operation and must not run in a request/DB lock or
inside the serving inference path. Use an operator background task or CLI
and feed the verified destination record to lifecycle planning. Do not
publish paths or reviewer identities in tenant-facing model lists.

## Qualification

`python3 -m unittest discover -s tests -p test_model_distribution.py -v`
covers a real local filesystem CLI publish/fetch/verify, process exit and
resumption (unfinished transient file discarded), deliberately bounded
progress, independent copies with incremental local reuse, concurrent
publisher deduplication, capacity enforcement and corrupted/linked files.
The artifacts are tiny synthetic Safetensors fixtures, not real model
weights. No GPU, engine, NFS server, SFS provider or multi-host storage
failover is exercised by those local tests. Actual cross-host provisioning,
permissions, storage caching throughput, recovery and physical durability
need separate qualification.

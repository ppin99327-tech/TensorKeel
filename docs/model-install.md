# Install reviewed local model artifacts

The TensorKeel model manager is an **opt-in operator tool**, shared by the
local CLI and an authorized administrative interface. It does not install
Python packages, execute a model, automatically change the Hub configuration,
start a vLLM engine or download anything. There is no GPU or commercial
authorization implicit in an installed artifact. Runtime and license/FTO
review remain separate.

## 1. Prepare a pinned model locally

Use an operator-managed Linux machine with two separate, private directories
on suitable storage. The publication directory should be writable only by the
trusted model manager/operator; workers and estimators read its published
artifacts via a read-only mount. Do not use an untrusted shared staging
directory or a writable model mount.

```sh
mkdir -m 700 /srv/gf-model-staging /srv/gf-model-store
mkdir -m 700 /srv/gf-model-staging/example
mkdir -m 700 /srv/gf-model-staging/example/model
```

Choose a reviewed source repository and its immutable **full** commit SHA,
not a branch/tag such as `main`. Independently check that the exact weight
and tokenizer files, model architecture, license and pinned runtime permit
your intended use and distribution. A model being publicly downloadable is
not a commercial-use grant.

If you use Hugging Face, install the trusted official Hugging Face CLI
separately (this project will not install or invoke it). For an explicitly
operator-authorized download, use the exact commit and file allowlist;
never download or run a repository's arbitrary Python, pickle, executable
or installer. Example for a standard safetensors/fast-tokenizer repository:

```sh
# Fill with the actual reviewed repository ID and 40-character commit hash.
REPO='organization/reviewed-model'
REV='REPLACE_WITH_EXACT_REVIEWED_COMMIT'
# Refuse non-commit values. Run the actual download yourself.
case "$REV" in *[!0-9a-f]*|'') exit 2;; esac
test "${#REV}" -eq 40 || exit 2
DOWNLOAD="$(mktemp -d)"
hf download "$REPO" --revision "$REV" --local-dir "$DOWNLOAD" \\
  --include 'config.json' 'generation_config.json' 'model.safetensors' \\
  'model-?????-of-?????.safetensors' 'model.safetensors.index.json' \\
  'tokenizer.json' 'tokenizer_config.json' 'special_tokens_map.json' \\
  'added_tokens.json' 'vocab.json' 'merges.txt' 'LICENSE' 'README.md'
```

The example is not a download instruction executed by TensorKeel. Adapt the
license filename/approved tokenizer subdirectory for the selected repository,
and follow the trusted installed CLI's documented syntax. Some downloads
create cache metadata and links: inspect and materialize **only** reviewed
regular files into the stage's `model/` tree. Do not copy the whole download
directory, `.cache`, repository metadata, links, hidden files, README from
another revision, pickle weights, custom Python, or installer scripts.
The validated model must use standard safetensors and a standard fast
`tokenizer.json`; images and custom-code/tokenizer architectures are not
automatically supported. Never use `trust_remote_code=True`.

### Prepare a stage in one CLI step

After the actual download, create a separate reviewed `review.json` as
described below. The new `prepare` subcommand checks and copies the tree
into a new staging ID, skips only the actual root .cache directory, refuses
unknown files and links, and verifies the copied bytes before publication.

```sh
python3 model_install.py --staging-root /srv/gf-model-staging --store-root /srv/gf-model-store \
  prepare --stage-id reviewed-model --download-root /absolute/path/to/gf-model-download \
  --review-file /absolute/path/to/review.json
```

The downloaded tree, review file and model roots are local operator-owned
paths; the web API cannot pass arbitrary file paths. Never reuse an existing
stage ID for different files. A prepared stage appears in the GUI catalog.

Alternatively create exactly this stage layout manually:

```text
/srv/gf-model-staging/example/
  review.json
  model/
    config.json
    generation_config.json          # optional
    tokenizer.json
    tokenizer_config.json           # optional
    LICENSE
    model.safetensors               # or standard shards plus exact index
```

If the approved tokenizer resides in a subdirectory, keep only its allowed
files beneath that directory and set the corresponding tokenizer_subpath.
The actual license document must be present as a root LICENSE/COPYING
UTF-8 text file; placeholder hashes or unreviewed/unknown license identifiers
are not accepted. Obtain its SHA-256:
```sh
sha256sum /srv/gf-model-staging/example/model/LICENSE
```

Create `review.json` yourself or through your existing review process,
substituting **real** values for every placeholder below. The KV bytes/token
and context are separately profiled/operator-reviewed parameters, not
automatically inferred from the model name or hidden-size guess.

```json
{
  "schema": "gpu-fabric-model-review-v1",
  "source": {
    "uri": "https://huggingface.co/organization/reviewed-model",
    "revision": "REPLACE_WITH_EXACT_40_OR_64_HEX_REVISION"
  },
  "license": {
    "spdx": "Apache-2.0",
    "file": "LICENSE",
    "sha256": "REPLACE_WITH_ACTUAL_64_HEX_LICENSE_SHA256",
    "reviewed_by": "REPLACE_WITH_REVIEWER",
    "reviewed_at": "YYYY-MM-DD",
    "reference": "REPLACE_WITH_REVIEW_RECORD"
  },
  "runtime": {
    "profile": "reviewed-model",
    "kv_bytes_per_token": 262144,
    "max_context": 4096,
    "tokenizer_subpath": "."
  }
}
```

The license label and runtime numbers above are illustrative only. They do
not assert anything about an actual model. The model manager validates the
format and the exact reviewed license bytes; it does not authenticate the
reviewer's identity, prove the model's origin or license rights, or conclude
legal clearance.

## 2. Plan, install, list and verify

Use the configured roots, not arbitrary client paths:

```sh
python3 model_install.py --staging-root /srv/gf-model-staging \\
  --store-root /srv/gf-model-store list-staged

python3 model_install.py --staging-root /srv/gf-model-staging \\
  --store-root /srv/gf-model-store plan --stage-id example
```

Inspect the generated review, manifest SHA-256, artifact ID, file count, byte
count and vLLM profile contract. The plan does not publish or start anything.
Then explicitly install the exact plan:

```sh
python3 model_install.py --staging-root /srv/gf-model-staging \\
  --store-root /srv/gf-model-store install --stage-id example \\
  --expected-plan-sha256 REPLACE_WITH_PLAN_SHA256

python3 model_install.py --staging-root /srv/gf-model-staging \\
  --store-root /srv/gf-model-store list

python3 model_install.py --staging-root /srv/gf-model-staging \\
  --store-root /srv/gf-model-store verify \\
  --artifact-id REPLACE_WITH_ARTIFACT_ID
```

The install copies and validates the same opened regular file streams,
recomputes the reviewed plan, verifies the destination with the existing
`model_manifest.verify`, fsyncs files/directories, freezes their ordinary
filesystem mode read-only, and renames the complete same-filesystem directory
into place. Changed stage contents, symlink/hardlink substitution, unsupported
files, incomplete/overlapping tensor data, invalid tokenizer, missing license,
insufficient space or mismatched plan fail without publishing an artifact.
Publication is serialized by a local filesystem lock, and an identical
artifact is idempotent. Neither chmod nor SHA-256 makes an untrusted
administrator unable to replace files: use trusted storage ownership, read-only
worker mounts, and verify the published hashes before runtime enrollment.
No hostile-writer/multi-host filesystem semantics are promised; use one trusted
local manager and an operator-reviewed storage workflow.

The published directory is:
```text
/srv/gf-model-store/<artifact-id>/
  model/          # read-only validated artifact tree
  manifest.json   # existing TensorKeel model_manifest schema
  review.json
  record.json
```

`list` verifies bounded metadata/identity but does not re-read tensor bytes;
`verify` rehashes the full tree and checks data structure and read-only
modes. These operations can take significant time for large models. The
hard ceilings are 2 TiB artifact bytes, 4096 files, 500,000 tensors across
weights, 16 MiB per safetensors header and 256 MiB aggregate JSON metadata;
no model data is loaded into a tensor runtime.

## 3. Use the same backend from an admin UI

The request surface is deliberately small; operators configure
`staging_root` and `store_root` on the service, never from a browser request.
The methods return JSON-serializable objects:

- `ModelStore(staging_root, store_root).list_staged()`: curated stage IDs.
- `plan({"stage_id":"example"})`: read-only validated plan with
  `plan_sha256`, `artifact_id`, manifest and review hashes, profile, review,
  byte/file/tensor counts and configuration snippets.
- `install({"stage_id":"example"}, expected_plan_sha256)`: explicit
  commit of that reviewed plan; immutable artifact ID/idempotent response.
- `list_models()`: metadata-only installed records.
- `verify_model(artifact_id)`: full revalidation, only a 64-hex artifact ID.

Do not expose these methods to ordinary tenants. Hashing/copying must run in
a bounded, serialized background operator job; do not block a gateway
transaction or hold the scheduler lock. No direct arbitrary path/URL,
remote download, model execution, license metadata override or automatic
runtime activation should be accepted by a graphical client.

## 4. Manually enroll a reviewed model profile

The returned `inference_profile` contains the exact local model and
tokenizer paths, external manifest path/hash, KV bytes/token estimate and
maximum context. Insert it under the returned `profile` in your reviewed Hub
config. The returned `slice_contract` is the matching
`software_slices.models[profile]` declaration for heterogeneous slices.
For Kubernetes add the actual existing read-only PVC and model mount root
(`model_claim`, `model_mount_path`); if your PVC is mounted at a different
container path, translate the three model/tokenizer/manifest paths using the
same artifact ID. Do not fabricate a claim or mount the stage writable into
the worker.

The installation does not enroll a worker, create a Kubernetes object, change
live slice reservations, restart a runtime or claim an architecture works.
Use the normal coordinated configuration migration/rollout and explicitly
verify the target runtime, license review and actual CUDA/vLLM acceptance.

## Local synthetic acceptance

```sh
python3 -m unittest discover -s tests -p 'test_model_install.py' -v
```

The tests use actual CLI subprocesses, filesystem operations, small synthetic
safetensors bytes and metadata; no model download, runtime execution, GPU,
cloud service or paid resource is used.

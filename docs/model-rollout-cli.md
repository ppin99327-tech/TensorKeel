# Reviewed model rollout helper

`model_rollout.py` combines the existing immutable ModelStore stage and
dedicated single-replica serving-launch workflow. It is a local operator CLI,
not a new tenant-facing install endpoint. It downloads nothing, verifies
reviewed artifact metadata and contents, requires the existing fixed NVIDIA
lifecycle, private TLS endpoint identity and durable PostgreSQL apply gate,
and cannot expose arbitrary URLs or shell commands.

Use existing `model_install.py prepare` to bring a vetted stage into the
operator-curated staging directory (license review, safe model format,
tokenizer and immutable downloaded revision still required). Construct
a local trusted configuration:

```json
{
  "schema": "gf-model-rollout-v1",
  "staging_root": "/operator/staged",
  "stage_id": "approved-model",
  "launch": {
    "schema": "gf-serving-launch-config-v1",
    "journal_root": "/operator/private-journal",
    "artifact_source_root": "/operator/published",
    "repository_root": "/operator/shared-models",
    "template": {},
    "serving_plane": {},
    "tenant_ids": ["reviewed-tenant"],
    "pg_dsn_env": "GF_SERVING_DB_DSN",
    "allow_rollback": false
  }
}
```

Replace the empty objects with the **complete, reviewed** existing
`serving_launch.py` template and serving plane configuration. Paths must
exist, permission requirements remain unchanged. The template artifact
ID, manifest/review digest and runtime contract must match the staged
bytes exactly; derive these from `model_install.py plan` first.

```sh
python3 model_rollout.py --config /operator/rollout.json plan > reviewed-rollout.json
```

This reads and verifies the stage, checks template/static gate identity and
the local storage/journal roots. Review the complete generated plan,
including immutable install digest, exact launch/rollback plan, replica,
artifact and top-level `rollout_sha256`. It does not run Kubernetes or
create a published artifact. This hash is a content binding and operator
confirmation, **not a cryptographic signer identity or legal approval**.

Optionally install and verify only (no cluster changes):

```sh
python3 model_rollout.py --config /operator/rollout.json install reviewed-rollout.json \
  --confirm-rollout-sha256 <reviewed-hash> --execute
```

Or perform install/verified publication and approved initial one-wave
launch with the same immutable plan:

```sh
python3 model_rollout.py --config /operator/rollout.json run reviewed-rollout.json \
  --confirm-rollout-sha256 <reviewed-hash> --execute --wait-seconds 120
```

This repeats preflight and exact digest matching, uses existing content
addressed idempotent installation, then delegates to the existing
LaunchWorkflow with its private journal, exact Kubernetes ownership,
apply/activation fences, fresh readiness and TLS/model checks. Success only
on confirmed active phase. A wait exit or error does not imply rollback or
safe replay; inspect status before reissuing the identical approved plan:

```sh
python3 model_rollout.py --config /operator/rollout.json status
```

Status reads the durable journal even if the stage has been archived and
does not inspect or mutate Kubernetes. A repeated run still requires
the reviewed stage to be present; if archived, use the existing
`serving_launch.py` run against the approved installed verified artifact.
Do not edit journal data manually. Ambiguous actual apply requires the
existing separate explicit operator reconciliation. Physical GPU, cross-host
shared storage and production workload acceptance remain separate gates.

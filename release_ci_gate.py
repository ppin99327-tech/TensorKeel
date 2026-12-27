"""Check a private CI evidence export against the exact planned source release.

Offline consistency only; does not authenticate GitHub exports, verify a
publisher's signature/attestation, grant legal approval or publish anything.
"""
import argparse
import hashlib
import io
import json
from pathlib import Path
import re
from verify_release import validate, unique_object

SHA = re.compile(r"[0-9a-f]{64}\Z")
COMMIT = re.compile(r"[0-9a-f]{40}\Z")
REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
# Exact default GitHub matrix job names of the reviewed 0.44 workflow.
REQUIRED_JOBS = frozenset({
    "offline (3.10)", "offline (3.12)", "cpu-release-rehearsal",
    "postgres", "kubernetes", "browser", "pg-only",
    "development-pool-diagnostic", "cuda-worker-oci",
    "engine-oci (vllm)", "engine-oci (sglang)",
    "llama-security-repair", "distributed-security-repair",
    "network-policy", "identity-unix-transport",
    "cnpg (1, 0)", "cnpg (2, 30)", "cnpg (3, 30)",
})
LIMIT = 128 * 1024 * 1024


def read_file(path, limit=LIMIT):
    p = Path(path)
    if p.is_symlink() or not p.is_file():
        raise ValueError("regular evidence file required")
    with p.open("rb") as f:
        data = f.read(limit + 1)
    if not data or len(data) > limit:
        raise ValueError("empty or oversized evidence")
    return data


def read_json(path, limit=32 * 1024 * 1024):
    return json.loads(read_file(path, limit), object_pairs_hook=unique_object)


def verify_ci_archive(archive, expected_sha, reviewed_commit, repository,
                      run, jobs, evidence_sha):
    if not SHA.fullmatch(expected_sha) or not SHA.fullmatch(evidence_sha):
        raise ValueError("explicit approved and CI-reported source SHA-256 required")
    if not COMMIT.fullmatch(reviewed_commit) or not REPO.fullmatch(repository):
        raise ValueError("exact commit and repository required")
    source = read_file(archive)
    digest = hashlib.sha256(source).hexdigest()
    if digest != expected_sha or digest != evidence_sha:
        raise ValueError("CI source hash and approved source bytes differ")
    root, count = validate(io.BytesIO(source))
    if (not isinstance(run, dict) or run.get("head_sha") != reviewed_commit
        or run.get("path", "").split("@", 1)[0] != ".github/workflows/ci.yml"
        or (run.get("repository") or {}).get("full_name") != repository
        or (run.get("head_repository") or {}).get("full_name") != repository
        or run.get("status") != "completed" or run.get("conclusion") != "success"
        or type(run.get("id")) is not int or run["id"] <= 0
        or type(run.get("run_attempt")) is not int or run["run_attempt"] <= 0):
        raise ValueError("same-repository, same-commit successful Verification run required")
    if not isinstance(jobs, dict) or not isinstance(jobs.get("jobs"), list):
        raise ValueError("complete attempt-specific jobs response required")
    rows = jobs["jobs"]
    # Endpoint is documented in maintainer runbook; max 100 and expected 18.
    if jobs.get("total_count") != len(rows) or len(rows) != len(REQUIRED_JOBS):
        raise ValueError("incomplete or unexpected CI matrix coverage")
    names = set()
    ids = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("invalid job record")
        if (row.get("name") not in REQUIRED_JOBS or row["name"] in names
            or type(row.get("id")) is not int or row["id"] <= 0 or row["id"] in ids
            or row.get("run_id") != run["id"] or row.get("head_sha") != reviewed_commit
            or ("run_attempt" in row and row["run_attempt"] != run["run_attempt"])
            or ("workflow_name" in row and row["workflow_name"] != "Verification")
            or row.get("status") != "completed" or row.get("conclusion") != "success"):
            raise ValueError("unexpected, duplicate, stale or unsuccessful matrix job")
        names.add(row["name"]); ids.add(row["id"])
    if names != REQUIRED_JOBS:
        raise ValueError("missing required matrix job")
    return {"scope": "OFFLINE_CI_EXPORT_CONSISTENCY_ONLY",
            "source_root": root, "source_manifest_files": count,
            "source_sha256": digest, "repository": repository,
            "reviewed_commit": reviewed_commit, "run_id": run["id"],
            "run_attempt": run["run_attempt"], "job_count": len(names),
            "same_commit_job_coverage_consistent": True,
            "attempt_endpoint_must_be_authenticated_separately": True,
            "github_export_authentication_verified": False,
            "artifact_attestation_verified": False,
            "runtime_vulnerability_gate_verified": False,
            "publication_authorized": False}


def verify_full_scan(root, variant, image_config):
    """Recheck raw full-image scanner inputs and freshness using the existing
    strict scanner checks. Local config ID is not a registry manifest digest.
    """
    from ci_image_audit import qualify_inventory, verify_hosted_binding, vulnerability_gate
    if not re.fullmatch(r"[a-z0-9-]{1,80}", variant):
        raise ValueError("invalid variant")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_config):
        raise ValueError("explicit OCI config digest required")
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("regular evidence directory required")
    paths = {key: root / value for key, value in {
        "syft": f"{variant}.syft.json", "cdx": f"{variant}.cdx.json",
        "grype": f"{variant}.grype.json", "pip": f"{variant}-pip.json",
        "db": "db.json", "gate": f"{variant}.gate.json"}.items()}
    raw = {k: read_file(v) for k, v in paths.items()}
    files = {k: json.loads(v, object_pairs_hook=unique_object) for k, v in raw.items()}
    result = qualify_inventory(files["syft"], files["cdx"], files["grype"],
                               files["db"], image_config, files["pip"])
    binding = verify_hosted_binding(files["syft"], files["cdx"], files["grype"],
                                    files["db"], image_config)
    gate = vulnerability_gate(files["grype"]["matches"])
    if files["gate"] != gate or gate["blocked"] or result["engineering_scan_passed"] is not True:
        raise ValueError("strict vulnerability gate blocked or disagreed with stored result")
    return {"scope": "RAW_OCI_CONFIG_SCAN_RECHECK_ONLY",
            "variant": variant, "local_image_config_id": image_config,
            "evidence_sha256": {k: hashlib.sha256(v).hexdigest() for k, v in raw.items()},
            "qualification": result, "source_binding_checks": binding,
            "registry_manifest_attestation_verified": False,
            "distribution_rights_verified": False,
            "publication_authorized": False}


def verify_native_report(root, role, image_config):
    """Recheck actual native CUDA/serving/repair lab output layouts."""
    from ci_image_audit import qualify_inventory, verify_hosted_binding, vulnerability_gate
    from gpu_image_lab import check_scan
    if role not in {"cuda-worker", "engine", "llama-repair", "distributed-repair"}:
        raise ValueError("explicit reviewed native lab layout required")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_config):
        raise ValueError("explicit OCI config digest required")
    root = Path(root)
    if root.is_symlink() or not root.is_dir():
        raise ValueError("regular evidence directory required")
    summary = read_json(root/"summary.json")
    hashes = summary.get("evidence_sha256")
    if not isinstance(hashes, dict) or not hashes:
        raise ValueError("native evidence hash inventory required")
    raw = {}
    def load(name):
        if name not in raw:
            raw[name] = read_file(root/name)
            if hashlib.sha256(raw[name]).hexdigest() != hashes.get(name):
                raise ValueError("native evidence hash mismatch: " + name)
        return json.loads(raw[name], object_pairs_hook=unique_object)
    syft, cdx, grype, db = (load(n) for n in
                             ("image.syft.json", "image.cdx.json", "image.grype.json", "db.json"))
    inspect = load("image-inspect.json")
    if (not isinstance(inspect, list) or len(inspect) != 1
        or inspect[0].get("Id") != image_config):
        raise ValueError("native image inspect identity mismatch")
    if role == "engine":
        if summary.get("scope") != "PRIVATE_CPU_ENGINE_OCI_SCAN":
            raise ValueError("wrong engine evidence scope")
        result = qualify_inventory(syft, cdx, grype, db, image_config,
                                   load("metadata.json")["built"]["packages"])
    elif role == "cuda-worker":
        if summary.get("profile") != "cuda":
            raise ValueError("wrong CUDA worker evidence scope")
        inv = load("metadata.json")
        result = qualify_inventory(syft, cdx, grype, db, image_config,
                                   inv["runtime"]["packages"])
        if inv["base"]["packages"]:
            qualify_inventory(syft, cdx, grype, db, image_config, inv["base"]["packages"])
        # Current CUDA Ubuntu bootstrap emits a complete OS package inventory.
        packages = {p["name"]: p["version"] for p in inv["runtime"]["packages"]}
        result = check_scan(syft, cdx, grype, db, image_config, {"packages": packages},
                            os_runtime_inventory=load("os-runtime-inventory.json"))
    else:
        inv = load("runtime-inventory.json")
        if role == "llama-repair":
            from ci_llama_hardened import validate_probe
            if summary.get("scope") != "PRIVATE_CPU_LLAMA_SECURITY_REPAIR":
                raise ValueError("wrong llama repair evidence scope")
            versions = validate_probe(inv)["packages"]
        else:
            from ci_distributed_hardened import validate_final
            if summary.get("scope") != "PRIVATE_CPU_DISTRIBUTED_SECURITY_REPAIR":
                raise ValueError("wrong distributed repair evidence scope")
            versions = validate_final(inv, load("base-inventory.json"))
        result = check_scan(syft, cdx, grype, db, image_config, {"packages": versions},
                            os_runtime_inventory=inv["os_packages"])
    binding = verify_hosted_binding(syft, cdx, grype, db, image_config)
    gate = vulnerability_gate(grype["matches"])
    if (gate["blocked"] or result.get("engineering_scan_passed") is not True
        or summary.get("engineering_scan_passed") is not True
        or summary.get("local_image_config_id") != image_config
        or summary.get("blocking_matches") != result["blocking_matches"]
        or summary.get("vulnerability_matches_by_severity") != result["vulnerability_matches_by_severity"]):
        raise ValueError("native OCI scan blocked or stored summary inconsistent")
    return {"scope": "RAW_NATIVE_OCI_CONFIG_SCAN_RECHECK_ONLY",
            "role": role, "local_image_config_id": image_config,
            "rechecked_evidence_sha256": {k: hashlib.sha256(v).hexdigest() for k, v in raw.items()},
            "qualification": result, "source_binding_checks": binding,
            "registry_manifest_attestation_verified": False,
            "distribution_rights_verified": False, "publication_authorized": False}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="command", required=True)
    ci = subs.add_parser("ci")
    for name in ("archive", "source-sha256", "ci-source-sha256", "commit", "repository",
                 "run-json", "jobs-json"):
        ci.add_argument("--"+name, required=True)
    scan = subs.add_parser("scan")
    for name in ("root", "variant", "image-config"):
        scan.add_argument("--"+name, required=True)
    native = subs.add_parser("native-scan")
    native.add_argument("--root", required=True)
    native.add_argument("--role", choices=("cuda-worker", "engine", "llama-repair", "distributed-repair"), required=True)
    native.add_argument("--image-config", required=True)
    args = p.parse_args()
    if args.command == "ci":
        r = verify_ci_archive(args.archive, args.source_sha256, args.commit,
                              args.repository, read_json(args.run_json),
                              read_json(args.jobs_json), args.ci_source_sha256)
    elif args.command == "scan":
        r = verify_full_scan(args.root, args.variant, args.image_config)
    else:
        r = verify_native_report(args.root, args.role, args.image_config)
    print(json.dumps(r, indent=2))


if __name__ == "__main__":
    main()

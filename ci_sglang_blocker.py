"""Reproduce the exact SGLang 1.0.1 public-wheel dependency security blocker.

Offline metadata inspection only: no package installation, model, engine,
Docker, GPU, network requests, policy override, or qualification claim.
"""
import argparse
from email import policy
from email.parser import BytesParser
import hashlib
import json
from pathlib import Path
import re
import sys
import zipfile

ENGINE_VERSION = "1.0.1"
WHEEL_NAME = "sglang-1.0.1-cp312-cp312-manylinux_2_34_x86_64.whl"
WHEEL_SHA256 = "5afc54852b2842395dbac8ab3ac5fb8f87442a1ce0d2dac2accb1009c8d6ab15"
WHEEL_SIZE = 48185563
METADATA_NAME = "sglang-1.0.1.dist-info/METADATA"
PILLOW_LIMIT = (13, 0, 0)
PILLOW_AFFECTED_MAX = (12, 3, 0)
ADVISORY_ID = "GHSA-8g5g-8vmr-9782"
CVE = "CVE-2026-112403"
TRANSFORMERS_ADVISORY = "GHSA-p9cj-vqc4-6qf6"
TRANSFORMERS_CVE = "CVE-2026-145808"
BASE_MANIFEST = "a16ff533a5371d52e283766f4aac59e6b63c745fb61faec87f8ea0a0c3821c90"
BASE_CONFIG = "98177bef0bcf2b9623abdb87115fb5ece1fad8ffd4f3047aacfe4890b7ab1a09"
SOURCES = {
    "sglang-pypi.json": "https://pypi.org/pypi/sglang/1.0.1/json",
    "sglang-index.json": "https://pypi.org/simple/sglang/",
    "pillow-index.json": "https://pypi.org/simple/pillow/",
    "pillow-12.3.0.json": "https://pypi.org/pypi/pillow/12.3.0/json",
    "pillow-13.0.0.json": "https://pypi.org/pypi/pillow/13.0.0/json",
    "ghsa-8g5g-8vmr-9782.json": "https://api.github.com/advisories/GHSA-8g5g-8vmr-9782",
    "transformers-5.19.0.json": "https://pypi.org/pypi/transformers/5.19.0/json",
    "transformers-5.25.0.json": "https://pypi.org/pypi/transformers/5.25.0/json",
    "ghsa-p9cj-vqc4-6qf6.json": "https://api.github.com/advisories/GHSA-p9cj-vqc4-6qf6",
}
EXPECTED_DIRECT = {
    "pillow<13", "torch==2.15.0", "transformers==5.19.0",
    "cuda-toolkit[nvcc]", "torchaudio==2.11.1", "torchvision==0.29.2",
}
MAX_JSON = 16 * 1024 * 1024
MAX_METADATA = 1024 * 1024


def need(condition, message):
    if not condition:
        raise ValueError(message)


def sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha_file(path):
    p = Path(path)
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def read_bound(path, limit):
    p = Path(path)
    need(not p.is_symlink() and p.is_file() and 0 < p.stat().st_size <= limit,
         "bounded regular evidence input required")
    b = p.read_bytes()
    need(0 < len(b) <= limit, "evidence file grew beyond bound")
    return b


def read_metadata(path, expected_hash=WHEEL_SHA256, expected_size=WHEEL_SIZE):
    p = Path(path)
    need(not p.is_symlink() and p.is_file() and p.name == WHEEL_NAME and
         p.stat().st_size == expected_size and sha_file(p) == expected_hash,
         "SGLang exact reviewed wheel identity differs")
    with zipfile.ZipFile(p) as z:
        entries = [x for x in z.infolist() if x.filename.endswith(".dist-info/METADATA")]
        need(len(entries) == 1 and entries[0].filename == METADATA_NAME and
             0 < entries[0].file_size <= MAX_METADATA,
             "unexpected wheel metadata identity or size")
        raw = z.read(entries[0])  # no extracting or importing the wheel
    need(len(raw) <= MAX_METADATA, "wheel metadata grew beyond bound")
    m = BytesParser(policy=policy.default).parsebytes(raw)
    need(not m.defects and m.get_all("Name") == ["sglang"] and
         m.get_all("Version") == [ENGINE_VERSION] and
         m.get_all("Requires-Python") == [">=3.11"],
         "wheel metadata project/version/platform differs")
    requires = m.get_all("Requires-Dist", [])
    need(EXPECTED_DIRECT <= set(requires) and
         [r for r in requires if re.match(r"(?i)^pillow(?:\W|$)", r)] == ["pillow<13"],
         "official Pillow/Torch/CUDA dependency contract changed; re-review required")
    return {"wheel_sha256": expected_hash, "wheel_bytes": expected_size,
            "metadata_sha256": sha_bytes(raw), "requires_python": str(m["Requires-Python"]),
            "observed_direct_requirements": sorted(EXPECTED_DIRECT),
            "pillow_requirement": "pillow<13"}


def collect_stable(index, name):
    need(type(index) is dict and index.get("name", "").lower() == name and
         type(index.get("versions")) is list and 0 < len(index["versions"]) <= 10000 and
         all(isinstance(v, str) and len(v) <= 128 for v in index["versions"]),
         "unexpected project simple-index identity")
    # Official releases are ordinary X.Y.Z strings. Other version shapes
    # (post-release, rc, etc.) are not used as evidence of a patched release.
    # If an unreviewed stable post-release could satisfy the conflicting bound,
    # fail closed for re-review rather than silently ignoring it.
    versions = []
    for v in index["versions"]:
        if re.fullmatch(r"\d+\.\d+\.\d+", v):
            versions.append(tuple(int(x) for x in v.split(".")))
        else:
            prefix = re.match(r"^(\d+)\.(\d+)\.(\d+)", v)
            if prefix:
                base = tuple(int(x) for x in prefix.groups())
                if (name == "pillow" and PILLOW_AFFECTED_MAX <= base < PILLOW_LIMIT or
                        name == "sglang" and base >= (1, 0, 1)):
                    raise ValueError("unreviewed release variant; re-review required")
    need(bool(versions), "simple index lacks stable release evidence")
    return sorted(set(versions))


def version_text(v):
    return ".".join(map(str, v))


def inspect(directory):
    d = Path(directory)
    need(d.is_dir() and not d.is_symlink(), "regular local evidence directory required")
    data, hashes = {}, {}
    for name in SOURCES:
        raw = read_bound(d / name, MAX_JSON)
        data[name] = json.loads(raw)
        hashes[name] = sha_bytes(raw)
    m = read_metadata(d / WHEEL_NAME)
    release = data["sglang-pypi.json"]
    need(release["info"]["name"].lower() == "sglang" and
         release["info"]["version"] == ENGINE_VERSION and
         EXPECTED_DIRECT <= set(release["info"]["requires_dist"]),
         "PyPI SGLang release metadata differs")
    files = [x for x in release["urls"] if x.get("filename") == WHEEL_NAME]
    need(len(files) == 1 and files[0]["size"] == WHEEL_SIZE and
         files[0]["digests"]["sha256"] == WHEEL_SHA256 and
         files[0].get("yanked") is False and
         files[0]["url"].startswith("https://files.pythonhosted.org/"),
         "PyPI release file record does not bind exact inspected wheel")
    stable = collect_stable(data["pillow-index.json"], "pillow")
    below = [v for v in stable if v < PILLOW_LIMIT]
    need(below and max(below) == PILLOW_AFFECTED_MAX and PILLOW_LIMIT in stable,
         "Pillow stable release range changed; independent re-review required")
    e_versions = collect_stable(data["sglang-index.json"], "sglang")
    need(max(e_versions) == (1, 0, 1), "new SGLang stable release available; independent re-review required")
    a = data["ghsa-8g5g-8vmr-9782.json"]
    need(a.get("ghsa_id") == ADVISORY_ID and a.get("cve_id") == CVE and
         a.get("severity") == "critical" and a.get("withdrawn_at") is None,
         "critical advisory identity changed; independent re-review required")
    vuln = [v for v in a["vulnerabilities"] if v["package"]["ecosystem"] == "pip" and
            v["package"]["name"].lower() == "pillow"]
    need(len(vuln) == 1 and vuln[0]["vulnerable_version_range"] == "<= 12.3.0" and
         vuln[0]["first_patched_version"] == "13.0.0", "Pillow advisory dependency ranges changed")
    pv = data["pillow-12.3.0.json"]
    pp = data["pillow-13.0.0.json"]
    for obj, version in ((pv, "12.3.0"), (pp, "13.0.0")):
        need(obj["info"]["name"].lower() == "pillow" and obj["info"]["version"] == version,
             "Pillow version-specific PyPI metadata mismatch")
    missing = [x for x in pv["vulnerabilities"] if x.get("withdrawn") is None and
               (x.get("id") == ADVISORY_ID or ADVISORY_ID in x.get("aliases", []) or
                CVE in x.get("aliases", []))]
    need(missing and all("13.0.0" in x.get("fixed_in", []) for x in missing),
         "PyPI critical advisory does not corroborate reviewed fixed version")
    remaining_13 = sorted({x["id"] for x in pp["vulnerabilities"] if x.get("withdrawn") is None})
    ta = data["ghsa-p9cj-vqc4-6qf6.json"]
    need(ta.get("ghsa_id") == TRANSFORMERS_ADVISORY and ta.get("cve_id") == TRANSFORMERS_CVE and
         ta.get("severity") == "high" and ta.get("withdrawn_at") is None,
         "Transformers high advisory identity changed; independent re-review required")
    tv = [v for v in ta["vulnerabilities"] if v["package"]["ecosystem"] == "pip" and
          v["package"]["name"].lower() == "transformers"]
    need(len(tv) == 1 and tv[0]["vulnerable_version_range"] == "< 5.25.0" and
         tv[0]["first_patched_version"] == "5.25.0", "Transformers advisory ranges changed")
    t_old, t_new = data["transformers-5.19.0.json"], data["transformers-5.25.0.json"]
    for obj, version in ((t_old, "5.19.0"), (t_new, "5.25.0")):
        need(obj["info"]["name"].lower() == "transformers" and obj["info"]["version"] == version,
             "Transformers version-specific PyPI metadata mismatch")
    t_refs = [x for x in t_old["vulnerabilities"] if x.get("withdrawn") is None and
              (x.get("id") == TRANSFORMERS_ADVISORY or TRANSFORMERS_ADVISORY in x.get("aliases", []) or
               TRANSFORMERS_CVE in x.get("aliases", []))]
    need(t_refs and all("5.25.0" in x.get("fixed_in", []) for x in t_refs),
         "PyPI Transformers advisory does not corroborate reviewed fixed version")
    remaining_transformers = sorted({x["id"] for x in t_new["vulnerabilities"] if x.get("withdrawn") is None})
    return {"scope": "OFFLINE_PUBLIC_PACKAGE_DEPENDENCY_SECURITY_REVIEW_ONLY",
            "status": "BLOCKED_NO_OFFICIAL_COMPATIBLE_PATCHED_PILLOW_RELEASE",
            "manifest": "sha256:" + BASE_MANIFEST, "upstream_config": "sha256:" + BASE_CONFIG,
            "sglang_latest_observed_stable": version_text(max(e_versions)),
            **m, "latest_stable_pillow_below_13": version_text(max(below)),
            "advisory": {"ghsa": ADVISORY_ID, "cve": CVE, "severity": "critical",
                         "affected": "<=12.3.0", "first_fix": "13.0.0"},
            "published_stable_candidate_satisfies_both": False,
            "pillow_13_reported_open_advisories": remaining_13,
            "additional_exact_dependency_advisory": {
                "dependency": "transformers==5.19.0", "ghsa": TRANSFORMERS_ADVISORY,
                "cve": TRANSFORMERS_CVE, "severity": "high", "affected": "<5.25.0",
                "first_fix": "5.25.0", "exact_pin_excludes_fix": True},
            "transformers_5_25_reported_open_advisories": remaining_transformers,
            "metadata_rewritten": False, "wheel_installed": False, "image_built": False,
            "full_image_scanned": False, "runtime_validated": False,
            "engineering_scan_passed": False, "gpu_execution_verified": False,
            "commercial_approval": False,
            "source_urls": SOURCES, "raw_metadata_sha256": hashes,
            "next_step": "independent upstream/fork version review and exact wheel/image requalification; do not force-override Pillow or Transformers constraints"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-dir", required=True, type=Path)
    a = parser.parse_args()
    try:
        print(json.dumps(inspect(a.evidence_dir), indent=2, sort_keys=True))
    except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile) as e:
        print(json.dumps({"scope": "OFFLINE_PUBLIC_PACKAGE_DEPENDENCY_SECURITY_REVIEW_ONLY",
                          "status": "REVIEW_REQUIRED", "reason": str(e),
                          "engineering_scan_passed": False, "runtime_validated": False,
                          "gpu_execution_verified": False, "commercial_approval": False}), file=sys.stderr)
    # This gate is intentionally never an artifact or launch qualification.
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

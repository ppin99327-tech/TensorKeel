"""Verify internal signed source-publication review; never publish or certify rights."""
import argparse
import io
import json
import math
from pathlib import Path
import re
import subprocess
import tempfile
import time

from compliance import read_limited, strict_json, sha, hash_value
from verify_release import validate, MAX_UNCOMPRESSED

SCHEMA = "tensorkeel-source-rights-review-v1"
SCOPE = "source-only-technology-preview"
MARKET = re.compile(r"[A-Z]{2}")
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:-(?:rc|alpha|beta)[0-9]+)?")
REQUIRED = ("source_ownership", "third_party_notices", "architecture_boundary", "maintainer_publication_approval")
BOUNDARY = {"nvidia_only": True, "application_layer_logical_sharing": True,
            "hami_code_or_technique": False, "mps": False, "mig": False,
            "cuda_interception": False, "hard_vram_isolation_claim": False,
            "runtime_images_or_model_weights": False}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def nonempty(value):
    return type(value) is str and 0 < len(value.strip()) <= 512


def review(value, now, label):
    require(type(value) is dict and set(value) == {"reference", "reviewer", "reviewed_at", "expires_at", "decision"},
            f"missing exact review evidence: {label}")
    require(nonempty(value["reference"]) and nonempty(value["reviewer"]) and value["decision"] == "approved",
            f"review not approved: {label}")
    dates = (value["reviewed_at"], value["expires_at"])
    require(all(type(x) in (int, float) and math.isfinite(x) for x in dates) and 0 < dates[0] <= now < dates[1],
            f"review expired or future-dated: {label}")


def gate(archive, manifest, signature, public_key, public_key_sha256, version, markets, now=None):
    """All approvals are internal attestations tied to exact bytes/target markets.

    The trusted reviewer key hash must originate independently from the review.
    A pass permits review of this evidence only; not publication or deployment.
    """
    now = time.time() if now is None else now
    require(type(now) in (int, float) and math.isfinite(now) and now > 0, "invalid review clock")
    require(type(version) is str and VERSION.fullmatch(version), "explicit release version required")
    require(isinstance(markets, (list, tuple)) and 0 < len(markets) <= 249 and
            all(type(m) is str and MARKET.fullmatch(m) for m in markets) and len(set(markets)) == len(markets),
            "explicit unique two-letter target markets required")
    blob = read_limited(archive, MAX_UNCOMPRESSED)
    root, count = validate(io.BytesIO(blob))
    require(root == f"tensorkeel-{version}/", "archive root/version mismatch")
    raw = read_limited(manifest, 2 * 1024 * 1024)
    sig = read_limited(signature, 16384)
    pub = read_limited(public_key, 65536)
    require(hash_value(public_key_sha256) and sha(pub) == public_key_sha256, "reviewer key pin mismatch")
    # Verify the same byte snapshots which are parsed below, not mutable input paths.
    with tempfile.TemporaryDirectory(prefix="tk-source-rights-") as d:
        path = Path(d)
        for name, data in (("review", raw), ("sig", sig), ("pub", pub)):
            (path / name).write_bytes(data)
            (path / name).chmod(0o600)
        checked = subprocess.run(["openssl", "dgst", "-sha256", "-verify", str(path / "pub"),
                                  "-signature", str(path / "sig"), str(path / "review")],
                                 capture_output=True, timeout=10)
        require(checked.returncode == 0, "invalid review signature")
    record = strict_json(raw)
    keys = {"schema", "scope", "version", "source_sha256", "review_id", "template_only",
            "boundary", "reviews", "market_fto_reviews"}
    require(type(record) is dict and set(record) == keys, "invalid review schema")
    require(record["schema"] == SCHEMA and record["scope"] == SCOPE and record["template_only"] is False,
            "source-only non-template review required")
    require(record["version"] == version and record["source_sha256"] == sha(blob), "review does not match exact source archive/version")
    require(nonempty(record["review_id"]), "review ID required")
    boundary = record["boundary"]
    require(type(boundary) is dict and set(boundary) == set(BOUNDARY) and
            all(boundary[k] is v for k, v in BOUNDARY.items()), "architecture boundary review mismatch")
    reviews = record["reviews"]
    require(type(reviews) is dict and set(reviews) == set(REQUIRED), "all source rights reviews required")
    for name in REQUIRED:
        review(reviews[name], now, name)
    fto = record["market_fto_reviews"]
    require(type(fto) is dict and set(fto) == set(markets), "exact target-market FTO reviews required")
    for market in markets:
        review(fto[market], now, market)
    return {"scope": SCOPE, "version": version, "source_sha256": sha(blob), "archive_manifest_files": count,
            "review_sha256": sha(raw), "review_id": record["review_id"], "markets": sorted(markets),
            "internal_review_attestation_verified": True, "publication_performed": False,
            "legal_clearance_verified": False, "runtime_distribution_approved": False,
            "production_qualified": False}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    for flag in ("archive", "manifest", "signature", "public-key", "public-key-sha256", "version"):
        p.add_argument("--" + flag, required=True)
    p.add_argument("--market", action="append", required=True)
    a = p.parse_args(argv)
    try:
        print(json.dumps(gate(a.archive, a.manifest, a.signature, a.public_key,
                              a.public_key_sha256, a.version, a.market), indent=2))
        return 0
    except (OSError, ValueError, TypeError, subprocess.SubprocessError) as e:
        # No signed contents, internal references or key material echoed.
        p.exit(2, "source rights gate refused: " + str(e) + "\n")


if __name__ == "__main__":
    raise SystemExit(main())

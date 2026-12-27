"""Deterministic source-only archive builder. No upload, publish or signing.

The maintainer reviews source-release-files.txt as a positive file inventory.
Generated evidence, local credentials and arbitrary new files are never added.
The checksum manifest authenticates content integrity, not publisher identity.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import zipfile

LIST = "source-release-files.txt"
MANIFEST = "source-checksums.json"
MAX_FILE = 8 * 1024 * 1024
MAX_TOTAL = 64 * 1024 * 1024
# Restricted, portable names; no ambiguous separator or case-insensitive pair.
PATH = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*")
VERSION = re.compile(r"[0-9]+\.[0-9]+(?:\.[0-9]+)?(?:-(?:rc|alpha|beta)[0-9]+)?")
FORBIDDEN_SUFFIX = {".pem", ".key", ".p12", ".pfx", ".sig", ".db", ".sqlite", ".zip",
                    ".tar", ".gz", ".whl", ".safetensors", ".pt", ".pth", ".log"}
FORBIDDEN_COMPONENTS = {".git", ".env", ".ssh", ".aws", ".venv", ".codex", ".agents", "__pycache__", "node_modules"}
KEY_PATTERNS = [
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----"),
    re.compile(rb"\b(?:gh[pousr]_[A-Za-z0-9_]{30,}|github_pat_[A-Za-z0-9_]{50,})\b"),
    re.compile(rb"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"),
]
EPOCH=(1980,1,1,0,0,0)


def safe_name(name: str) -> None:
    if not PATH.fullmatch(name) or "\\" in name or name == MANIFEST:
        raise ValueError("unsafe release path")
    p=PurePosixPath(name)
    parts=[x.lower() for x in p.parts]
    if any(x in {".",".."} or x in FORBIDDEN_COMPONENTS or x.endswith(".") for x in parts) or p.suffix.lower() in FORBIDDEN_SUFFIX:
        raise ValueError("forbidden release path")


def get_entries(root: Path) -> list[str]:
    path=root/LIST
    if path.is_symlink() or not path.is_file():
        raise ValueError("reviewed source inventory required")
    entries=path.read_text(encoding="utf-8").splitlines()
    if not entries or entries!=sorted(entries) or len(set(n.lower() for n in entries))!=len(entries) or LIST not in entries:
        raise ValueError("inventory must be sorted, unique, and include itself")
    for name in entries:safe_name(name)
    return entries


def actual_files(root:Path):
    for base, dirs, files in os.walk(root,followlinks=False):
        here=Path(base)
        for d in list(dirs):
            child=here/d
            if child.is_symlink():raise ValueError("symlink directory in source tree")
            if d in {".git","__pycache__"}:
                dirs.remove(d)
        for f in files:
            p=here/f
            if p.is_symlink():raise ValueError("symlink file in source tree")
            rel=p.relative_to(root).as_posix()
            if rel==MANIFEST:continue
            yield rel


def source_bytes(root:Path, entries:list[str]):
    observed=set(actual_files(root))
    if observed != set(entries):
        # Do not echo unreviewed filenames which may themselves contain secrets.
        raise ValueError(f"source inventory mismatch: {len(observed-set(entries))} unreviewed, {len(set(entries)-observed)} missing")
    data={}; total=0
    for name in entries:
        p=root/name
        st=p.stat()
        if not stat.S_ISREG(st.st_mode) or st.st_size>MAX_FILE:
            raise ValueError("source entry not regular or exceeds cap")
        b=p.read_bytes()
        if len(b)>MAX_FILE or b"\x00" in b:
            raise ValueError("binary or oversized source entry")
        try:b.decode("utf-8")
        except UnicodeDecodeError as e:raise ValueError("non-UTF-8 source entry") from e
        if any(pattern.search(b) for pattern in KEY_PATTERNS):
            raise ValueError("potential embedded secret; maintainer must review source")
        total+=len(b)
        if total>MAX_TOTAL:raise ValueError("release archive exceeds size cap")
        data[name]=b
    return data


def info(name:str):
    zi=zipfile.ZipInfo(name,EPOCH)
    zi.create_system=3
    zi.external_attr=(stat.S_IFREG|0o644)<<16
    # Store uncompressed for byte-reproducibility independent of zlib version.
    zi.compress_type=zipfile.ZIP_STORED
    return zi


def build(root:Path,output:Path,version:str):
    if not VERSION.fullmatch(version):raise ValueError("invalid version")
    root=root.resolve(); output=output.absolute()
    if output.resolve().is_relative_to(root):raise ValueError("archive output must be outside the source tree")
    if output.exists() or output.is_symlink():raise ValueError("refuse to overwrite existing archive")
    data=source_bytes(root,get_entries(root))
    checks={n:hashlib.sha256(b).hexdigest() for n,b in data.items()}
    data[MANIFEST]=(json.dumps(checks,indent=2,sort_keys=True)+"\n").encode("utf-8")
    prefix=f"tensorkeel-{version}/"
    created=False
    try:
        with output.open("xb") as fp:
            created=True
            with zipfile.ZipFile(fp,mode="w",allowZip64=False) as z:
                for n,b in sorted(data.items()):z.writestr(info(prefix+n),b)
        return {"scope":"DETERMINISTIC_SOURCE_ONLY_NOT_PUBLISHED","version":version,
                "files":len(checks),"sha256":hashlib.sha256(output.read_bytes()).hexdigest(),
                "archive_bytes":output.stat().st_size,"manifest_sha256":hashlib.sha256(data[MANIFEST]).hexdigest(),
                "published":False,"signed":False,"runtime_scan":False,"commercial_approval":False}
    except Exception:
        if created:output.unlink(missing_ok=True)
        raise


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path(__file__).resolve().parent)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--version",required=True)
    a=p.parse_args();print(json.dumps(build(a.root,a.output,a.version),indent=2))

if __name__=="__main__":main()

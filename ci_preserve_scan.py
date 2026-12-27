"""Retain only bounded private OCI scan JSON under explicitly authorized runner temp."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil

ALLOW=re.compile(r"(?:db|summary|metadata|image-inspect|base-identity|disk-gate|os-runtime-inventory|[a-z0-9-]+(?:\.(?:cdx|syft|grype|gate)|-pip))\.json\Z")
LABEL=re.compile(r"[a-z0-9][a-z0-9-]{0,50}\Z")
LIMIT=128*1024*1024
TOTAL=1024*1024*1024


def preserve(work,destination,runner_temp,label):
    """No registry/remote upload. Separate new private per-run directory."""
    runner=Path(runner_temp).resolve(strict=True);target=Path(destination)
    if not target.is_absolute() or not LABEL.fullmatch(label):raise ValueError("absolute authorized evidence path and label required")
    real=target.resolve()
    if real==runner or runner not in real.parents:raise ValueError("evidence path must be within runner temp")
    if any(p.is_symlink() for p in (target,*target.parents) if p!=runner and runner in p.resolve().parents):
        raise ValueError("symlinked evidence path refused")
    target.mkdir(mode=0o700,parents=True,exist_ok=True)
    sub=target/label
    sub.mkdir(mode=0o700,exist_ok=False)
    total=0;files=[]
    for p in sorted(Path(work).iterdir()):
        if not ALLOW.fullmatch(p.name) or not p.is_file() or p.is_symlink():continue
        size=p.stat().st_size
        if size<=0 or size>LIMIT or total+size>TOTAL:raise ValueError("scan JSON exceeds retention limit")
        # Retain complete JSON only. Partial output is not qualified evidence.
        with p.open("rb") as f:raw=f.read(LIMIT+1)
        try:json.loads(raw)
        except (ValueError,UnicodeError):continue
        with (sub/p.name).open("xb") as f:f.write(raw)
        files.append(p.name);total+=size
    (sub/"retention.json").write_text(json.dumps({"scope":"private runner evidence retention only","files":files,
                                                "bytes":total,"engineering_qualification_not_implied":True},indent=2)+"\n")
    print("OCI_SCAN_EVIDENCE_RETAINED",label,len(files),total)
    return files


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("work");p.add_argument("destination");p.add_argument("runner_temp");p.add_argument("label")
    a=p.parse_args();preserve(a.work,a.destination,a.runner_temp,a.label)


if __name__=="__main__":main()

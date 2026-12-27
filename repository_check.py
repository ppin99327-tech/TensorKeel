"""Read-only first-release Git inventory check. No remotes, commits or pushes.

Compares the Git index against the reviewed source-only archive inventory.
Run after staging reviewed files, or within a clean existing checkout.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
from package_source import get_entries, source_bytes

ROOT=Path(__file__).resolve().parent

def git(root,*args):
    return subprocess.run(["git","-C",str(root),*args],check=True,
                          stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=30).stdout

def check(root):
    root=Path(root).resolve()
    top=Path(git(root,"rev-parse","--show-toplevel").decode().strip()).resolve()
    if top!=root:raise ValueError("reviewed source root must be the Git checkout root")
    entries=get_entries(root)
    # Also use the deterministic packer's regular-file, secret-shape, and
    # positive local inventory checks rather than trusting ignored files.
    contents=source_bytes(root,entries)
    records=git(root,"ls-files","--stage","-z").decode().split("\0")[:-1]
    index={}
    for record in records:
        metadata,name=record.split("\t",1)
        mode,oid,stage=metadata.split()
        if stage!="0" or name in index:raise ValueError("Git index has unresolved merge entries")
        if mode not in ("100644","100755"):raise ValueError("non-regular Git index entry")
        index[name]=oid
    if set(index)!=set(entries):
        raise ValueError("Git index does not match reviewed source inventory")
    algorithm=git(root,"rev-parse","--show-object-format").decode().strip()
    if algorithm not in ("sha1","sha256"):raise ValueError("unrecognized Git object format")
    # Compare the actual Git blob hashes, even if assume-unchanged or
    # skip-worktree bits make ordinary git diff overlook modified bytes.
    for name,raw in contents.items():
        digest=hashlib.new(algorithm,b"blob "+str(len(raw)).encode()+b"\0"+raw).hexdigest()
        if digest!=index[name]:raise ValueError("working-tree source differs from staged or committed content")
    return {"scope":"LOCAL_GIT_INDEX_AND_SOURCE_INVENTORY_ONLY","files":len(entries),
            "exact_inventory":True,"working_tree_matches_index":True,"remote_contacted":False,
            "published":False,"runtime_security_scan":False}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=ROOT)
    a=p.parse_args()
    try:print(json.dumps(check(a.root),indent=2))
    except (OSError,ValueError,subprocess.SubprocessError) as e:p.exit(2,"repository inventory refused: "+type(e).__name__+"\n")

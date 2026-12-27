"""Hash local immutable model artifact trees without loading model code.
Review manifest SHA256 is evidence of expected bytes, not evidence of license rights.
"""
import argparse,json,hashlib,os
from pathlib import Path,PurePosixPath
def digest(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for block in iter(lambda:f.read(1024*1024),b""):h.update(block)
    return h.hexdigest()
def files(root):
    root=Path(root).resolve()
    if not root.is_dir():raise ValueError("model root must be a directory")
    found={}
    for base,dirs,names in os.walk(root,followlinks=False):
        for n in dirs:
            if (Path(base)/n).is_symlink():raise ValueError("symlinked model directories require materialization")
        for n in names:
            p=Path(base)/n
            if p.is_symlink() or not p.is_file():raise ValueError("only regular immutable model files allowed")
            key=p.relative_to(root).as_posix();found[key]={"sha256":digest(p),"bytes":p.stat().st_size}
    if not found:raise ValueError("empty model root")
    return found
def create(root,target):
    root=Path(root).resolve();target=Path(target).resolve()
    if target.is_relative_to(root):raise ValueError("manifest must be outside model tree")
    data={"schema":"gpu-fabric-model-manifest-v1","files":files(root)}
    with open(target,"x") as f:json.dump(data,f,sort_keys=True,separators=(",",":"))
    return digest(target)
def verify(root,manifest,expected):
    if digest(manifest)!=expected:raise ValueError("model manifest SHA256 mismatch")
    d=json.loads(Path(manifest).read_text())
    if d.get("schema")!="gpu-fabric-model-manifest-v1" or d.get("files")!=files(root):raise ValueError("model artifact tree differs from reviewed manifest")
    return True
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("action",choices=["create","verify"]);p.add_argument("--root",required=True);p.add_argument("--manifest",required=True);p.add_argument("--sha256");a=p.parse_args()
    print(create(a.root,a.manifest) if a.action=="create" else verify(a.root,a.manifest,a.sha256))

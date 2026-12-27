"""Prepare and verify a minimal offline GPU Worker image context.
No resource provisioning, package downloads, registry pushes or automatic remote
builder use. Build requires an explicit local-engine endpoint and approval.
"""
import argparse
import email
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

ROOT=Path(__file__).resolve().parent
CUDA_NOBLE_BASE="ubuntu:24.04@sha256:2cdbdced2e493da98397988c0b9d4da21e8d4e4294a9bda51ee17d2df95e246a"
CUDA_CA_BOOTSTRAP="python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76"

def trusted_dockerfile(profile,base):
    if profile=="cuda" and base==CUDA_NOBLE_BASE:
        return ROOT/"deploy/images/Dockerfile.cuda-worker-noble"
    return ROOT/"deploy/images"/f"Dockerfile.{profile}-worker"

BASE=re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}")
HASH=re.compile(r"[0-9a-f]{64}")
PKG=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
VERSION=re.compile(r"[A-Za-z0-9][A-Za-z0-9.+!_-]*")
UPSTREAM={"download.pytorch.org","download-r2.pytorch.org","files.pythonhosted.org","pypi.nvidia.com"}
APP={"worker.py","software_slices.py","slice_executor.py","vllm_slice_executor.py","broker.py","inference.py","telemetry.py","kv.py","sqlite_security.py",
     "supervise_vllm.py","model_manifest.py","gpu_runtime_check.py","gpu_worker_entry.py",
     "LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"}


def norm(v):
    return re.sub(r"[-_.]+","-",v).lower()


def sha(p):
    h=hashlib.sha256()
    with open(p,"rb") as f:
        for block in iter(lambda:f.read(1024*1024),b""):h.update(block)
    return h.hexdigest()


def require(ok,message):
    if not ok:raise ValueError(message)


def parse_exact(path,expected):
    out={}
    for line in path.read_text().splitlines():
        if not line.strip() or line.startswith("#"):continue
        m=re.fullmatch(r"([A-Za-z0-9_.-]+)==([A-Za-z0-9.+!_-]+) --hash=sha256:([0-9a-f]{64})",line)
        require(m is not None,"invalid pinned extra dependency")
        name,ver,h=m.groups();key=norm(name);require(key not in out,"duplicate extra dependency")
        out[key]={"version":ver,"sha256":h}
    require(set(out)==set(expected),"unexpected pinned wheel inventory")
    return out


def parse_extra(path):
    return parse_exact(path,{"typing-extensions","pip"})


def cuda_pins(root=ROOT):
    runtime=json.loads((root/"docs/evidence/a100-runtime.json").read_text())
    installed= {norm(n):v for n,v in runtime["installed"]}
    assert runtime["torch"]=="2.14.1+cu126" and runtime["cuda"]=="12.6"
    lock=root/"docs/evidence/a100-torch-cu126.lock"
    require(sha(lock)==runtime["torch_lock_sha256"],"historical CUDA lock differs from recorded actual VM")
    out={}
    for line in lock.read_text().splitlines():
        m=re.fullmatch(r"([A-Za-z0-9_.-]+) @ (\S+) --hash=sha256:([0-9a-f]{64})",line)
        require(m is not None,"unexpected wheel-lock format")
        n,url,h=m.groups();n=norm(n);u=urlsplit(url)
        require(u.scheme=="https" and u.hostname in UPSTREAM and not(u.username or u.password or u.query or u.fragment),"nonreviewed upstream wheel")
        fname=PurePosixPath(unquote(u.path)).name
        require(fname.endswith(".whl") and n in installed and n not in out,"wheel missing or duplicate in runtime inventory")
        out[n]={"version":installed[n],"sha256":h,"file":fname}
    require(len(out)==28,"unexpected CUDA wheel count")
    # Candidate-only replacement for active setuptools advisories. Never
    # rewrite the historical real A100 evidence or imply this new runtime
    # has already passed hardware acceptance.
    security=parse_exact(root/"requirements-gpu-worker-security.lock",{"setuptools"})["setuptools"]
    require(out["setuptools"]["version"]=="78.1.0" and security["version"]=="84.1.0","unexpected reviewed setuptools security overlay")
    out["setuptools"]={**security,"file":"setuptools-84.1.0-py3-none-any.whl"}
    for n,p in parse_extra(root/"requirements-gpu-worker-extra.lock").items():
        require(n not in out,"duplicate dependency")
        out[n]=p
    require(out["torch"]["version"]==runtime["torch"],"unexpected torch runtime")
    return out


def read_vllm_spec(path):
    raw=json.loads(Path(path).read_text())
    require(type(raw) is dict and set(raw)=={"python","torch","cuda","vllm","transformers"},"reviewed vLLM versions required")
    require(raw["python"]=="3.12" and all(type(raw[k]) is str and VERSION.fullmatch(raw[k]) for k in ("torch","cuda","vllm","transformers")),"only explicit reviewed versions and Python 3.12 supported")
    return {"profile":"vllm","python":raw["python"],"machine":"x86_64","libc":"glibc","torch":raw["torch"],"cuda":raw["cuda"],
            "packages":{k:raw[k] for k in ("torch","vllm","transformers")}}


def configuration(profile,base,runtime_spec=None):
    require(isinstance(base,str) and BASE.fullmatch(base),"immutable reviewed repository@sha256 base image required")
    if profile=="cuda":
        require(runtime_spec is None,"CUDA profile uses recorded exact runtime lock")
        pins=cuda_pins()
        spec={"profile":"cuda","python":"3.12","machine":"x86_64","libc":"glibc","torch":"2.14.1+cu126","cuda":"12.6",
              "packages":{n:p["version"] for n,p in sorted(pins.items())}}
    elif profile=="vllm":
        require(runtime_spec is not None,"explicit upstream vLLM runtime package versions required")
        pins={};spec=read_vllm_spec(runtime_spec)
    else:raise ValueError("unknown profile")
    return {"schema":"gpu-fabric-gpu-image-context-v1","profile":profile,"base_image":base,"platform":"linux/amd64","expected_runtime":spec,"pins":pins}


def wheel_meta(path):
    with zipfile.ZipFile(path) as z:
        # The distribution's metadata lives at the wheel archive root.
        # Vendored libraries may legitimately carry their own nested .dist-info
        # trees (for example setuptools/_vendor/...). They are not the wheel's
        # identity. Never select an arbitrary nested or first matching member.
        members=[]
        for entry in z.infolist():
            filename=entry.filename
            if not filename.endswith(".dist-info/METADATA"):continue
            parts=filename.split("/")
            require("\\" not in filename and all(part not in ("",".","..") for part in parts),
                    "noncanonical wheel metadata path")
            if len(parts)==2:members.append(entry)
        require(len(members)==1 and 0 < members[0].file_size <= 1024*1024,
                "wheel metadata ambiguous/oversized")
        member=members[0]
        # A metadata payload must not be a directory or a Unix symbolic link.
        require(not member.is_dir() and (member.external_attr >> 16 & 0o170000) in (0,0o100000),
                "wheel metadata must be regular")
        meta=email.message_from_bytes(z.read(member))
        directory=member.filename.split("/")[0][:-len(".dist-info")]
    names,versions=meta.get_all("Name",[]),meta.get_all("Version",[])
    require(len(names)==len(versions)==1,"wheel metadata missing/duplicate name/version")
    n,v=names[0],versions[0]
    require(n and v and PKG.fullmatch(n) and VERSION.fullmatch(v),"wheel metadata missing name/version")
    # PEP 427 wheel distribution/version identity. Keep spelling differences
    # in the distribution name normalized; retain the exact pinned version.
    distribution,sep,version=directory.rpartition("-")
    require(sep and PKG.fullmatch(distribution) and norm(distribution)==norm(n) and version==v,
            "wheel root metadata directory differs from name/version")
    return norm(n),v


def verify_wheels(wheelhouse,pins):
    p=Path(wheelhouse)
    require(p.is_dir() and not p.is_symlink(),"explicit local wheelhouse required")
    indexed={x["sha256"]:n for n,x in pins.items()}
    require(len(indexed)==len(pins),"duplicate wheel hashes")
    found={}
    for f in sorted(p.iterdir()):
        require(f.is_file() and not f.is_symlink() and f.name.endswith(".whl") and not f.name.startswith("."),"wheelhouse must contain only regular wheels")
        h=sha(f);n=indexed.get(h)
        require(n is not None and n not in found,"unexpected/duplicate wheel digest")
        require(pins[n].get("file",f.name)==f.name,"wheel filename differs from reviewed upstream")
        actual,ver=wheel_meta(f)
        require(actual==n and ver==pins[n]["version"],"wheel metadata differs from reviewed inventory")
        found[n]=f
    require(set(found)==set(pins),"missing exact reviewed wheel(s)")
    return found


def prepare(profile,base,output,runtime_spec=None,wheelhouse=None):
    cfg=configuration(profile,base,runtime_spec)
    out=Path(output)
    require(not out.exists() and not out.is_symlink(),"output directory must not already exist")
    if profile=="cuda":
        require(wheelhouse is not None,"verified offline wheelhouse required")
        wheels=verify_wheels(wheelhouse,cfg["pins"])
    else:
        require(wheelhouse is None,"vLLM base image must already contain its reviewed runtime")
        wheels={}
    # Build only a narrowed application source context, not the full project,
    # hidden files, user configuration, auth materials or model data.
    out.mkdir(parents=False, mode=0o700)
    (out/"app").mkdir()
    try:
        for n in sorted(APP):
            source=ROOT/n;require(source.is_file() and not source.is_symlink(),"missing trusted application source")
            shutil.copyfile(source,out/"app"/n)
        shutil.copyfile(trusted_dockerfile(profile,base),out/"Dockerfile")
        (out/"expected-runtime.json").write_text(json.dumps(cfg["expected_runtime"],sort_keys=True,indent=2)+"\n")
        if wheels:
            (out/"wheelhouse").mkdir()
            for n,f in sorted(wheels.items()):
                dest=out/"wheelhouse"/f.name
                shutil.copyfile(f,dest)
                require(sha(dest)==cfg["pins"][n]["sha256"],"wheel changed during copy")
            def lock(names):return "".join(f"{n}=={cfg['pins'][n]['version']} --hash=sha256:{cfg['pins'][n]['sha256']}\n" for n in names)
            (out/"requirements-build-pip.lock").write_text(lock(["pip"]))
            (out/"requirements-gpu-worker.lock").write_text(lock(sorted(set(wheels)-{"pip"})))
        cfg["files"]={f.relative_to(out).as_posix():sha(f) for f in sorted(out.rglob("*")) if f.is_file()}
        (out/"build-manifest.json").write_text(json.dumps(cfg,sort_keys=True,indent=2)+"\n")
        verify_context(out)
    except BaseException:
        shutil.rmtree(out)
        raise
    return {"scope":"LOCAL_OFFLINE_CONTEXT_PREPARED","profile":profile,"files":len(cfg["files"]),"wheel_count":len(wheels),"build_manifest_sha256":sha(out/"build-manifest.json"),"image_built":False}


def verify_context(context):
    p=Path(context);require(p.is_dir() and not p.is_symlink(),"invalid context path")
    manifest=p/"build-manifest.json"
    require(manifest.is_file() and not manifest.is_symlink() and manifest.stat().st_size <= 1024*1024,"build manifest missing or oversized")
    cfg=json.loads(manifest.read_text())
    require(cfg["schema"]=="gpu-fabric-gpu-image-context-v1" and cfg["profile"] in ("cuda","vllm") and BASE.fullmatch(cfg["base_image"]) and cfg["platform"]=="linux/amd64","invalid build configuration")
    require(not any(f.is_symlink() for f in p.rglob("*")),"symlink in build context")
    found={f.relative_to(p).as_posix() for f in p.rglob("*") if f.is_file()}-{"build-manifest.json"}
    require(found==set(cfg["files"]),"unexpected or missing context file")
    require(all(not PurePosixPath(n).is_absolute() and ".." not in PurePosixPath(n).parts and HASH.fullmatch(h) and sha(p/n)==h for n,h in cfg["files"].items()),"context content differs from manifest")
    required={"Dockerfile","expected-runtime.json"}|{"app/"+n for n in APP}
    if cfg["profile"]=="cuda":
        pins=cuda_pins();require(cfg["pins"]==pins,"CUDA lock differs from exact reviewed source")
        wheels=verify_wheels(p/"wheelhouse",pins)
        required|={"requirements-build-pip.lock","requirements-gpu-worker.lock"}|{"wheelhouse/"+f.name for f in wheels.values()}
    else:require(cfg["pins"]=={},"unexpected vLLM dependency installation")
    require(found==required,"nonminimal context contains unapproved source or content")
    require(json.loads((p/"expected-runtime.json").read_text())==cfg["expected_runtime"],"runtime contract mismatch")
    # Rebind context to the actual trusted source inspection, rather than trust
    # a self-consistent attacker-supplied manifest of unrelated code.
    trusted=trusted_dockerfile(cfg["profile"],cfg["base_image"])
    require(sha(p/"Dockerfile")==sha(trusted),"unreviewed Dockerfile")
    for n in APP:
        require(sha(p/"app"/n)==sha(ROOT/n),"application source differs from reviewed checkout")
    if cfg["profile"]=="cuda":
        expected=configuration("cuda",cfg["base_image"])["expected_runtime"]
        require(cfg["expected_runtime"]==expected,"unexpected CUDA runtime")
        def lock(names):return "".join(f"{n}=={pins[n]['version']} --hash=sha256:{pins[n]['sha256']}\n" for n in names)
        require((p/"requirements-build-pip.lock").read_text()==lock(["pip"]) and (p/"requirements-gpu-worker.lock").read_text()==lock(sorted(set(pins)-{"pip"})),"unreviewed build lock")
    else:
        s=cfg["expected_runtime"];require(set(s)=={"profile","python","machine","libc","torch","cuda","packages"} and s["profile"]=="vllm" and s["python"]=="3.12" and s["machine"]=="x86_64" and s["libc"]=="glibc" and set(s["packages"])=={"vllm","torch","transformers"} and s["packages"]["torch"]==s["torch"] and all(type(v) is str and VERSION.fullmatch(v) for v in [s["cuda"],*s["packages"].values()]),"invalid vLLM runtime review")
    return cfg


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="mode",required=True)
    for mode in ("plan","prepare"):
        q=sub.add_parser(mode);q.add_argument("--profile",choices=["cuda","vllm"],required=True);q.add_argument("--base",required=True);q.add_argument("--runtime-spec")
        if mode=="prepare":
            q.add_argument("--wheelhouse");q.add_argument("--output",required=True)
    q=sub.add_parser("verify");q.add_argument("--context",required=True)
    a=p.parse_args()
    if a.mode=="plan":
        result=configuration(a.profile,a.base,a.runtime_spec);result.update(scope="PLAN_ONLY_NO_IMAGE",image_built=False,network_used=False)
    elif a.mode=="prepare":result=prepare(a.profile,a.base,a.output,a.runtime_spec,a.wheelhouse)
    else:
        cfg=verify_context(a.context);result={"scope":"OFFLINE_CONTEXT_INTEGRITY_ONLY","profile":cfg["profile"],"files_verified":len(cfg["files"]),"image_built":False}
    print(json.dumps(result,indent=2))


if __name__=="__main__":main()

"""Operator-controlled GPU image build/scanning lab, local engine only.

No registry push, cloud provisioning, scanner data upload or real GPU use.
Approved scanner release archives and fresh already-downloaded advisory DB are
required. A pass is an engineering scan gate, never publication/license/FTO.
"""
import argparse
import collections
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tarfile
import tempfile
import shutil
from gpu_image_delivery import verify_context, sha, require, norm, CUDA_NOBLE_BASE, CUDA_CA_BOOTSTRAP

IMAGE_ID=re.compile(r"sha256:[0-9a-f]{64}")
LOCAL_TAG=re.compile(r"gpu-fabric-local:[a-z0-9][a-z0-9._-]{0,70}")
TOOLS={"syft":("1.58.0","8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8"),
       "grype":("0.124.0","eac3d7bfde660dcf286c32da3e470e1dd957fe5fe31bf4b32967587b35fb28fe")}


def utc_now():
    return datetime.now(timezone.utc)


def check_db(db, now=None):
    require(db.get("valid") is True and isinstance(db.get("built"),str),"vulnerability database not valid/fresh")
    built=datetime.fromisoformat(db["built"].replace("Z","+00:00"))
    require(built.tzinfo is not None,"database timestamp timezone missing")
    age=((now or utc_now())-built).total_seconds()
    require(0 <= age <= 72*3600,"vulnerability database must be <=72 hours old and not future-dated")
    return {"built":built.isoformat(),"age_hours":round(age/3600,3),"schema":db.get("schemaVersion")}


def check_scan(syft, cdx, grype, db, imageid, runtime, now=None, *, os_runtime_inventory=None):
    require(IMAGE_ID.fullmatch(imageid),"local Docker image config ID required")
    require(syft.get("source",{}).get("type")=="image" and syft.get("source",{}).get("metadata",{}).get("imageID")==imageid,"native SBOM not bound to the local image ID")
    require(syft.get("descriptor",{}).get("name")=="syft" and syft.get("descriptor",{}).get("version")==TOOLS["syft"][0],"unexpected Syft tool identity")
    require(grype.get("descriptor",{}).get("name")=="grype" and grype.get("descriptor",{}).get("version")==TOOLS["grype"][0],"unexpected Grype tool identity")
    artifacts=syft.get("artifacts")
    require(isinstance(artifacts,list) and artifacts and cdx.get("bomFormat")=="CycloneDX" and bool(cdx.get("components")),"full image inventories required")
    types=collections.Counter(x.get("type") for x in artifacts)
    require(types["deb"]+types["apk"]+types["rpm"]>0,"OS packages must be cataloged")
    if os_runtime_inventory is None:
        require(types["python"]>0,"Python packages must be cataloged")
    else:
        # A minimal native llama.cpp image has only the distributor's Python
        # standard library, not pip dependencies. Require exact OS Python
        # inventory, and verify all dpkg-installed packages against native SBOM.
        require(isinstance(os_runtime_inventory,dict) and len(os_runtime_inventory)>5 and {"python3","python3.12","libpython3.12-stdlib"}<=os_runtime_inventory.keys(),"exact native Python OS inventory required")
        actual_os={(x.get("name"),x.get("version")) for x in artifacts if x.get("type")=="deb"}
        require(all((n,v) in actual_os for n,v in os_runtime_inventory.items()),"installed OS package/version absent from image inventory")
        require(bool(runtime["packages"])==bool(types["python"]) or not runtime["packages"],"runtime Python inventory is incomplete")
    installed=collections.defaultdict(set)
    for x in artifacts:
        if x.get("type")=="python" and isinstance(x.get("name"),str):
            installed[norm(x["name"])].add(x.get("version"))
    for n,v in runtime["packages"].items():
        require(v in installed[norm(n)],"runtime package/version absent from image inventory")
    matches=grype.get("matches")
    require(isinstance(matches,list),"missing Grype matches")
    require(not grype.get("ignoredMatches"),"ignored vulnerability matches not permitted in release gate")
    severity=collections.Counter()
    for m in matches:
        v=m.get("vulnerability",{})
        level=str(v.get("severity","unknown")).lower()
        severity[level]+=1
    blocked=sum(n for level,n in severity.items() if level not in {"medium","low","negligible"})
    return {"scope":"LOCAL_IMAGE_SCAN_GATE","local_image_config_id":imageid,"database":check_db(db,now),
            "packages":len(artifacts),"os_packages":types["deb"]+types["apk"]+types["rpm"],"python_packages":types["python"],
            "vulnerability_matches_by_severity":dict(severity),"blocking_matches":blocked,"engineering_scan_passed":blocked==0,
            "immutable_registry_manifest_verified":False,"commercial_approval":False,"gpu_execution_verified":False}


def scanner(archive,name,dest):
    ver,h=TOOLS[name];p=Path(archive)
    require(p.is_file() and not p.is_symlink() and sha(p)==h,"scanner archive differs from reviewed upstream digest")
    target=dest/name
    with tarfile.open(p,"r:gz") as t:
        matches=[x for x in t.getmembers() if x.name==name]
        require(len(matches)==1 and matches[0].isreg() and matches[0].size<=200*1024*1024,"unexpected scanner release archive")
        with t.extractfile(matches[0]) as inp, target.open("xb") as out:shutil.copyfileobj(inp,out)
    target.chmod(0o700)
    return str(target)


def run(args,env,timeout=1800,cwd=None):
    try:
        p=subprocess.run(args,check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env,timeout=timeout,cwd=cwd)
    except (OSError,subprocess.SubprocessError) as exc:
        # Command invocations here are restricted to local Docker and pinned
        # scanner tools, with an isolated environment and no credentials.
        # Preserve bounded diagnostics so an operator can fix a real failure.
        stderr=getattr(exc,"stderr",b"") or b""
        detail=stderr[-8192:].decode("utf-8","replace") if isinstance(stderr,bytes) else str(stderr)[-8192:]
        detail=re.sub(r"[\x00-\x08\x0b-\x1f\x7f]","?",detail)
        detail=re.sub(r"(?i)(authorization|token|password|secret)(\s*[:=]\s*)[^\s,;]+",r"\1\2<redacted>",detail)
        operation=Path(str(args[0])).name+(" "+str(args[3]) if str(args[0]).endswith("docker") and len(args)>3 else "")
        raise RuntimeError("authorized local image tool failed ("+operation+"); no release pass"+(": "+detail if detail else "")) from exc
    require(len(p.stdout)<=128*1024*1024,"oversized tool output")
    return p.stdout


def local_env(home,socket,db):
    require(Path(socket).is_absolute() and stat.S_ISSOCK(Path(socket).stat().st_mode),"local Unix Docker socket required")
    require(Path(db).is_dir() and not Path(db).is_symlink(),"explicit prepared advisory DB directory required")
    # No inherited registry tokens, Docker/Buildx context, scanner ignores,
    # proxy settings or publisher credentials.
    return {"PATH":os.environ.get("PATH","/usr/bin:/bin"),"HOME":str(home),"DOCKER_HOST":"unix://"+socket,
            "DOCKER_CONFIG":str(home/"docker"),"DOCKER_BUILDKIT":"1",
            "SYFT_CHECK_FOR_APP_UPDATE":"false","GRYPE_CHECK_FOR_APP_UPDATE":"false",
            "GRYPE_DB_CACHE_DIR":str(Path(db).resolve()),"GRYPE_DB_AUTO_UPDATE":"false",
            "GRYPE_DB_VALIDATE_BY_HASH_ON_START":"true","GRYPE_DB_VALIDATE_AGE":"true","GRYPE_DB_MAX_ALLOWED_BUILT_AGE":"72h",
            "LC_ALL":"C"}



def canonical_repo_digest(ref):
    """Docker strips tags from RepoDigests; normalize names without weakening digest binding."""
    if not isinstance(ref,str) or ref.count("@")!=1:return None
    repo,digest=ref.split("@",1)
    if not IMAGE_ID.fullmatch(digest):return None
    tail=repo.rsplit("/",1)[-1]
    if ":" in tail:repo=repo.rsplit(":",1)[0]
    parts=repo.split("/")
    if len(parts)==1:repo="docker.io/library/"+repo
    elif "." not in parts[0] and ":" not in parts[0] and parts[0]!="localhost":repo="docker.io/"+repo
    elif parts[0] in ("index.docker.io","registry-1.docker.io"):repo="docker.io/"+"/".join(parts[1:])
    if repo.startswith("docker.io/") and len(repo.split("/"))==2:repo="docker.io/library/"+repo.split("/")[1]
    return repo+"@"+digest

def verify_preloaded_base(ref,base,*,manifest_identity=False):
    expected=canonical_repo_digest(ref)
    observed={canonical_repo_digest(x) for x in (base.get("RepoDigests") or [])}
    require(expected is not None and expected in observed and base.get("Os")=="linux" and base.get("Architecture")=="amd64" and IMAGE_ID.fullmatch(base.get("Id","")),"preloaded reviewed linux/amd64 base required")
    known="docker.io/library/python@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76"
    # Docker containerd stores may identify a single-platform image by the
    # immutable manifest, not the config. Callers must independently verify
    # the storage driver and the exact expected manifest/config relationship.
    bound_manifest=manifest_identity and base["Id"]==expected.rsplit("@",1)[1]
    if expected==known:
        require(base["Id"]=="sha256:723f5e668f1236dad0dddf33cafd94cf6761ae91d42885cc04213133fb41d6d9" or bound_manifest,"reviewed Python amd64 config digest differs")
    if ref==CUDA_NOBLE_BASE:
        require(base["Id"]=="sha256:6226d003cc97b3276d3822186efd8a17356b0c186e7210dd1fd8fc71d2ec1969" or bound_manifest,"reviewed Ubuntu amd64 config digest differs")
    return base["Id"]

def signed_bootstrap_mode(cfg,approved):
    required=cfg["profile"]=="cuda" and cfg["base_image"]==CUDA_NOBLE_BASE
    require(required==approved,"signed Ubuntu bootstrap requires explicit opt-in; no other profile may use it")
    return required

def _hosted_scan_cleanup(context,out,docker,env,imageid,info):
    """Only explicit disposable GitHub-hosted builds may release intermediate cache."""
    require(os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("RUNNER_ENVIRONMENT")=="github-hosted","disposable hosted cleanup only")
    root=Path(os.environ["RUNNER_TEMP"]).resolve(strict=True);ctx=Path(context).resolve(strict=True)
    require(root in ctx.parents and ctx.name=="context" and ctx.parent.name.startswith("gf-cuda-image."),"owned ephemeral CUDA context required")
    wheel=ctx/"wheelhouse"
    require(wheel.is_dir() and not wheel.is_symlink(),"verified ephemeral wheelhouse required")
    before=shutil.disk_usage("/tmp").free
    # Final tagged image and its evidence remain. Only disposable build cache
    # and the previously byte-verified CI download context are removed.
    shutil.rmtree(wheel)
    run([*docker,"builder","prune","--all","--force"],env,180)
    current=json.loads(run([*docker,"image","inspect",imageid],env,30))[0]
    require(current["Id"]==imageid,"built image lost after pruning")
    after=shutil.disk_usage("/tmp").free
    size=info.get("Size")
    need_bytes=2*size+4*1024**3 if type(size) is int and size>0 else 25*1024**3
    (Path(out)/"disk-gate.json").write_text(json.dumps({"scope":"DISPOSABLE_HOSTED_SCAN_PREFLIGHT","image_bytes":size,"free_before":before,"free_after":after,"required_bytes":need_bytes,"passed":after>=need_bytes},indent=2))
    require(after>=need_bytes,"insufficient disk after disposable build-cache cleanup; scanner not started")

def build_scan(context,tag,out,socket,db,syft_archive,grype_archive,*,hosted_cleanup=False,signed_bootstrap=False):
    cfg=verify_context(context)
    bootstrap=signed_bootstrap_mode(cfg,signed_bootstrap)
    require(LOCAL_TAG.fullmatch(tag),"use a fresh gpu-fabric-local:<tag> only")
    out=Path(out);require(not out.exists(),"evidence output already exists")
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="gf-image-tools-") as tmp:
        home=Path(tmp);(home/"docker").mkdir()
        env=local_env(home,socket,db)
        syft=scanner(syft_archive,"syft",home);grype=scanner(grype_archive,"grype",home)
        docker=["docker","--host",env["DOCKER_HOST"]]
        # Confirm target tag does not exist; successful inspect is a refusal.
        q=subprocess.run([*docker,"image","ls","--filter","reference="+tag,"--format","{{.Repository}}:{{.Tag}}"],check=True,capture_output=True,text=True,env=env,timeout=30)
        require(tag not in q.stdout.splitlines(),"local image tag already exists")
        base=json.loads(run([*docker,"image","inspect",cfg["base_image"]],env,30))[0]
        base_id=verify_preloaded_base(cfg["base_image"],base)
        base_record={"base":cfg["base_image"],"canonical_digest":canonical_repo_digest(cfg["base_image"]),"image_id":base_id}
        if bootstrap:
            ca=json.loads(run([*docker,"image","inspect",CUDA_CA_BOOTSTRAP],env,30))[0]
            base_record["ca_bundle_source"]={"ref":CUDA_CA_BOOTSTRAP,"config_id":verify_preloaded_base(CUDA_CA_BOOTSTRAP,ca),"scope":"CERTIFICATE_BUNDLE_ONLY"}
            base_record["signed_ubuntu_snapshot"]="20261226T000000Z"
        (out/"base-identity.json").write_text(json.dumps(base_record))
        before=sha(Path(context)/"build-manifest.json")
        # Signed-bootstrap mode is confined to reviewed Dockerfile apt steps;
        # all wheel installation and runtime checks remain --network=none.
        # No pull, remote build context, registry publishing or GPU run.
        run([*docker,"build","--network="+("default" if bootstrap else "none"),"--pull=false","--platform=linux/amd64","--no-cache","--build-arg","BASE_IMAGE="+cfg["base_image"],"--tag",tag,str(Path(context).resolve())],env)
        require(sha(Path(context)/"build-manifest.json")==before,"build context manifest changed")
        verify_context(context)
        raw_info=run([*docker,"image","inspect",tag],env,30)
        (out/"image-inspect.json").write_bytes(raw_info)
        info=json.loads(raw_info)[0]
        imageid=info["Id"];require(IMAGE_ID.fullmatch(imageid),"image config ID missing")
        require(info["Config"].get("User")=="10001:10001","GPU worker image must be nonroot")
        py="/opt/gf-python/bin/python" if cfg["profile"]=="cuda" else "python3"
        probe=json.loads(run([*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--entrypoint",py,imageid,"/app/gpu_runtime_check.py","--spec","/app/expected-runtime.json"],env,180))
        require(probe.get("scope")=="PLATFORM_AND_IMPORT_CHECK_ONLY" and probe.get("gpu_validated") is False,"unexpected image probe")
        run([*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--entrypoint",py,imageid,"-m","pip","check"],env,120)
        inventory_code="""import hashlib,importlib.metadata as m,json,pathlib
print(json.dumps({'packages':[{'name':x.metadata['Name'],'version':x.version} for x in m.distributions()],
'notices':{n:hashlib.sha256((pathlib.Path('/app')/n).read_bytes()).hexdigest() for n in ('LICENSE','NOTICE','THIRD_PARTY_NOTICES.md')}}))
"""
        inventories={}
        for name,python in (("runtime",py),("base","python3")):
            inv=json.loads(run([*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--entrypoint",python,imageid,"-c",inventory_code],env,120))
            require(inv["notices"]=={n:sha(Path(__file__).resolve().parent/n) for n in ("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md")},"original project notices missing or changed")
            inventories[name]=inv
        if bootstrap:
            raw=run([*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--entrypoint","/usr/bin/dpkg-query",imageid,"-W","-f=${Package}\t${Version}\t${db:Status-Abbrev}\n"],env,120).decode()
            os_inventory={}
            for line in raw.splitlines():
                name,version,status=line.split("\t")
                if status.startswith("ii"):os_inventory[name]=version
            require({"python3","python3.12","libpython3.12-stdlib"}<=os_inventory.keys(),"Ubuntu native Python OS inventory missing")
            (out/"os-runtime-inventory.json").write_text(json.dumps(os_inventory,sort_keys=True))
        (out/"metadata.json").write_text(json.dumps(inventories))
        sc=home/"empty-syft.yaml";sc.write_text("{}\n")
        gc=home/"strict-grype.yaml";gc.write_text("ignore: []\nonly-fixed: false\n")
        status=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60))
        check_db(status)
        if hosted_cleanup:_hosted_scan_cleanup(context,out,docker,env,imageid,info)
        # Single native catalog pass emits both formats bound to the same local
        # OCI image and avoids a second image tar export on a small runner.
        sp=(out/"image.syft.json").resolve();cp=(out/"image.cdx.json").resolve()
        run([syft,"-c",str(sc),"docker:"+imageid,"-o","syft-json="+str(sp),"-o","cyclonedx-json="+str(cp)],env)
        require(all(x.is_file() and 0<x.stat().st_size<=128*1024*1024 for x in (sp,cp)),"missing or oversized native scanner outputs")
        sbom=sp.read_bytes();cdx=cp.read_bytes()
        scan=run([grype,"-c",str(gc),"sbom:"+str((out/"image.syft.json").resolve()),"-o","json"],env)
        (out/"image.grype.json").write_bytes(scan)
        db_after=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60))
        require(status.get("built")==db_after.get("built") and status.get("schemaVersion")==db_after.get("schemaVersion"),"database changed during scan")
        (out/"db.json").write_text(json.dumps(db_after))
        native,cdx_data,scan_data=map(json.loads,(sbom,cdx,scan))
        report=check_scan(native,cdx_data,scan_data,db_after,imageid,cfg["expected_runtime"])
        from ci_image_audit import verify_hosted_binding, qualify_inventory
        report.update(verify_hosted_binding(native,cdx_data,scan_data,db_after,imageid))
        for name,inv in inventories.items():
            if bootstrap and name=="base":
                check_scan(native,cdx_data,scan_data,db_after,imageid,cfg["expected_runtime"],os_runtime_inventory=os_inventory)
                if not inv["packages"]:continue
            qualify_inventory(native,cdx_data,scan_data,db_after,imageid,inv["packages"])
        report.update(context_manifest_sha256=before,profile=cfg["profile"],base_image=cfg["base_image"],local_tag=tag,runtime_import=probe,original_notices_verified=True,
                      evidence_sha256={f.name:sha(f) for f in out.iterdir()})
        (out/"summary.json").write_text(json.dumps(report,indent=2)+"\n")
        # Preserve reviewed local candidate and evidence for operator, never
        # remove images automatically or push them to a registry.
        return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--context",required=True);p.add_argument("--tag",required=True);p.add_argument("--evidence",required=True);p.add_argument("--docker-socket",default="/var/run/docker.sock")
    p.add_argument("--db",required=True);p.add_argument("--syft-archive",required=True);p.add_argument("--grype-archive",required=True)
    p.add_argument("--confirm-disposable-local-runner",action="store_true")
    p.add_argument("--confirm-disposable-hosted-cleanup",action="store_true")
    p.add_argument("--confirm-signed-ubuntu-bootstrap",action="store_true")
    a=p.parse_args()
    if not a.confirm_disposable_local_runner:p.error("explicit isolated local build/scanner approval required")
    report=build_scan(a.context,a.tag,a.evidence,a.docker_socket,a.db,a.syft_archive,a.grype_archive,hosted_cleanup=a.confirm_disposable_hosted_cleanup,signed_bootstrap=a.confirm_signed_ubuntu_bootstrap)
    print(json.dumps(report,indent=2))
    return 0 if report["engineering_scan_passed"] else 2
if __name__=="__main__":raise SystemExit(main())

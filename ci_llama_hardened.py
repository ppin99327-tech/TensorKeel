"""Repair/evaluate exact upstream server-only llama.cpp in private CPU OCI.

No model, GPU, registry push or commercial clearance. Snapshot signature checks
are mandatory; no advisory filtering. The only connected build step is the
fixed Ubuntu snapshot package update. Runtime start remains evaluation-blocked.
"""
import argparse,hashlib,json,os,platform,re,shutil,subprocess,sys,tempfile
from pathlib import Path
from ci_engine_image_audit import need,write_json,disk_free
from gpu_image_delivery import sha,norm
from gpu_image_lab import run,local_env,scanner,check_db,check_scan,verify_preloaded_base,IMAGE_ID
from ci_image_audit import verify_hosted_binding
from serving_image import APP,SCHEMA,validate_runtime,read_json
ROOT=Path(__file__).resolve().parent
BASE="ghcr.io/ggml-org/llama.cpp@sha256:4370d077ddbb5aa356a80d20dba8c09a6bc5e133fb0920f8cd75dba645b11f63"
CONFIG="sha256:9f9bbd20f1c148eb0f5aa85429e08175321545a740649516fe2e40edcfeb393e"
INDEX="sha256:e9f4ea45636bff0fee09f1f922ad8fdf8a23ed89ceb473ef3621a133cde1912c"
BINARY="d753ce1723d4410f86310ea4679be9fc0ace9dd183b0d3c46cb03811ca567db8"
REV="b580dc116e822c85138c7dfcfc396ec60645cb23"
SNAPSHOT="https://snapshot.ubuntu.com/ubuntu/20261226T000000Z/"
MIN_BYTES=35*1024**3
FORBIDDEN={"transformers","protobuf","torch","setuptools","pip","linux-libc-dev","build-essential","gcc","gcc-14","g++","g++-14","python3-pip","python3-dev","python3.12-dev","git"}
NOTICES=("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md")

def plan():
    return {"scope":"SERVER_ONLY_OCI_REPAIR_PLAN","base_image":BASE,"base_config":CONFIG,"index":INDEX,
            "upstream_revision":REV,"original_full_compressed_bytes":3735243969,"server_compressed_bytes":2671474458,
            "ubuntu_snapshot":SNAPSHOT,"minimum_free_bytes":MIN_BYTES,"binary_reference_sha256":BINARY,
            "image_built":False,"gpu_validated":False,"commercial_approval":False}

def runtime_spec():
    return validate_runtime({"schema":SCHEMA,"engine":"llama_cpp","base_image":BASE,"python":"3.12","cuda":"12.8",
        "minimum_driver":"525.60.13","compute_capabilities":["8.0","8.9","9.0"],"packages":{},
        "engine_binary":"/app/llama-server","engine_binary_sha256":BINARY,"engine_revision":REV,
        "review_reference":"evaluation-only:"+CONFIG,"mode":"generate"})

def context(path):
    p=Path(path);need(not p.exists() and not p.is_symlink(),"new repair context required")
    p.mkdir(mode=0o700);(p/"app").mkdir()
    for n in APP:shutil.copyfile(ROOT/n,p/"app"/n)
    shutil.copyfile(ROOT/"deploy/images/Dockerfile.llama-hardened",p/"Dockerfile")
    write_json(p/"serving-runtime.json",runtime_spec())
    write_json(p/"manifest.json",{"plan":plan(),"files":{x.relative_to(p).as_posix():sha(x) for x in p.rglob("*") if x.is_file()}})
    return verify_context(p)

def verify_context(p):
    p=Path(p);m=read_json(p/"manifest.json")
    expected={"Dockerfile","serving-runtime.json"}|{"app/"+n for n in APP}
    need(not any(x.is_symlink() for x in p.rglob("*")) and {x.relative_to(p).as_posix() for x in p.rglob("*") if x.is_file()}==expected|{"manifest.json"} and set(m["files"])==expected,"repair context inventory differs")
    need(m["plan"]==plan() and read_json(p/"serving-runtime.json")==runtime_spec(),"repair plan/runtime differs")
    for n,h in m["files"].items():
        need(h==sha(p/n),"repair context hash differs")
        if n!="serving-runtime.json":need(h==sha(ROOT/("deploy/images/Dockerfile.llama-hardened" if n=="Dockerfile" else n[4:])),"unreviewed source")
    return m

PROBE=r'''import hashlib,importlib.metadata as md,json,os,pathlib,platform,subprocess,sys
from pathlib import Path
p=Path("/app/llama-server")
h=hashlib.sha256()
with p.open("rb") as f:
 for b in iter(lambda:f.read(1048576),b""):h.update(b)
pk={}
for d in md.distributions():
 n=d.metadata.get("Name")
 if n:pk[n]=d.version
raw=subprocess.check_output(["dpkg-query","-W","-f=${db:Status-Abbrev}\t${Package}\t${Version}\n"],text=True)
installed={}
for line in raw.splitlines():
 status,name,version=line.split("\t")
 if status=="ii ":installed[name]=version
notices={n:hashlib.sha256((Path("/app")/n).read_bytes()).hexdigest() for n in ("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md")}
# TLS/urllib/model manager imports without running any model.
import ssl,urllib.request,sqlite3
import serving_image
assert os.getuid()==1000 and not Path("/dev/nvidiactl").exists()
print(json.dumps({"python":f"{sys.version_info.major}.{sys.version_info.minor}","machine":platform.machine(),"uid":os.getuid(),"binary_sha256":h.hexdigest(),"packages":pk,"os_packages":installed,"notices":notices,"cuda":".".join(os.environ["CUDA_VERSION"].split(".")[:2]),"gpu_validated":False}))
'''
def validate_probe(p):
    need(p["python"]=="3.12" and p["machine"]=="x86_64" and p["uid"]==1000 and p["cuda"]=="12.8" and p["gpu_validated"] is False,"unexpected runtime identity")
    need(p["binary_sha256"]==BINARY,"llama-server binary differs from full release")
    need(p["notices"]=={n:sha(ROOT/n) for n in NOTICES},"project notices missing")
    os_pk=p["os_packages"];py_pk=p["packages"]
    need(isinstance(os_pk,dict) and {"python3","python3.12","libpython3.12-stdlib"}<=os_pk.keys(),"minimal Python OS runtime missing")
    need(not (FORBIDDEN & {norm(n) for n in list(os_pk)+list(py_pk)}),"unexpected compiler, conversion or Python dependency in server runtime")
    return p

def audit(out,socket,db,syft_archive,grype_archive):
    need(platform.system()=="Linux" and platform.machine()=="x86_64","Linux amd64 CPU only")
    out=Path(out);need(not out.exists() and not out.is_symlink(),"new private evidence required");out.mkdir(mode=0o700)
    write_json(out/"plan.json",plan())
    with tempfile.TemporaryDirectory(prefix="gf-llama-repair-") as d:
        home=Path(d);(home/"docker").mkdir()
        env=local_env(home,socket,db);docker=["docker","--host",env["DOCKER_HOST"]]
        dockerroot=run([*docker,"info","--format","{{.DockerRootDir}}"],env,30).decode().strip()
        free={str(p):disk_free(p) for p in (out, dockerroot)}
        write_json(out/"preflight.json",{"free_bytes":free,"required":MIN_BYTES})
        need(all(n>=MIN_BYTES for n in free.values()),"insufficient disk; no image pull attempted")
        run([*docker,"pull","--platform=linux/amd64",BASE],env,1000)
        info=json.loads(run([*docker,"image","inspect",BASE],env,30))[0]
        baseid=verify_preloaded_base(BASE,info);need(baseid==CONFIG,"upstream config differs")
        actual=run([*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--entrypoint","sha256sum",baseid,"/app/llama-server"],env,90).decode().split()[0]
        need(actual==BINARY,"server and full release binaries differ")
        c=home/"context";m=context(c);h=sha(c/"manifest.json")
        tag="gpu-fabric-local:llama-repaired-"+h[:12]
        need(tag not in run([*docker,"image","ls","--filter","reference="+tag,"--format","{{.Repository}}:{{.Tag}}"],env,30).decode().splitlines(),"fresh image tag required")
        # Network only used to reach the fixed signed Ubuntu snapshot.
        run([*docker,"build","--pull=false","--platform=linux/amd64","--no-cache","--build-arg","BASE_IMAGE="+BASE,"--build-arg","CONTEXT_SHA256="+h,"--tag",tag,str(c)],env,1200)
        need(verify_context(c)==m and sha(c/"manifest.json")==h,"reviewed context changed")
        raw=run([*docker,"image","inspect",tag],env,30);(out/"image-inspect.json").write_bytes(raw)
        i=json.loads(raw)[0];iid=i["Id"];cfg=i["Config"]
        need(IMAGE_ID.fullmatch(iid) and i["Os"]=="linux" and i["Architecture"]=="amd64" and cfg["User"]=="1000:1000" and cfg["Entrypoint"]==["python3","/app/serving_image.py","run"] and cfg["Labels"]["gpu-fabric.context-sha256"]==h and cfg["Labels"]["gpu-fabric.evaluation-only"]=="true","built OCI identity differs")
        p=validate_probe(json.loads(run([*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--read-only","--tmpfs","/tmp:rw,noexec,nosuid,size=64m","--env","NVIDIA_VISIBLE_DEVICES=void","--env","CUDA_VISIBLE_DEVICES=","--entrypoint","python3",iid,"-c",PROBE],env,120)))
        write_json(out/"runtime-inventory.json",p)
        sc=home/"syft.yaml";sc.write_text("{}\n");gc=home/"grype.yaml";gc.write_text("ignore: []\nonly-fixed: false\n")
        syft=scanner(syft_archive,"syft",home);grype=scanner(grype_archive,"grype",home)
        status=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));check_db(status)
        sbom=run([syft,"-c",str(sc),"docker:"+iid,"-o","syft-json"],env)
        cdx=run([syft,"-c",str(sc),"docker:"+iid,"-o","cyclonedx-json"],env)
        (out/"image.syft.json").write_bytes(sbom);(out/"image.cdx.json").write_bytes(cdx)
        scan=run([grype,"-c",str(gc),"sbom:"+str((out/"image.syft.json").resolve()),"-o","json"],env)
        (out/"image.grype.json").write_bytes(scan)
        after=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));need(status.get("built")==after.get("built") and status.get("schemaVersion")==after.get("schemaVersion"),"advisory DB changed")
        write_json(out/"db.json",after)
        native,cdx_obj,grype_obj=map(json.loads,(sbom,cdx,scan))
        report=check_scan(native,cdx_obj,grype_obj,after,iid,{"packages":p["packages"]},os_runtime_inventory=p["os_packages"])
        report.update(verify_hosted_binding(native,cdx_obj,grype_obj,after,iid))
        report.update(scope="PRIVATE_CPU_LLAMA_SECURITY_REPAIR",base_image=BASE,base_config=CONFIG,context_sha256=h,ubuntu_snapshot=SNAPSHOT,image_built=True,nonroot_probe_verified=True,gpu_execution_verified=False,commercial_approval=False,engine_started=False,model_execution=False,evidence_sha256={x.name:sha(x) for x in out.iterdir()})
        write_json(out/"summary.json",report)
        return report

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=["plan","prepare","run"])
    for n in ("output","db","syft-archive","grype-archive"):p.add_argument("--"+n)
    p.add_argument("--docker-socket",default="/var/run/docker.sock")
    p.add_argument("--confirm-disposable-cpu-runner",action="store_true");p.add_argument("--confirm-public-base-evaluation-terms",action="store_true")
    a=p.parse_args()
    try:
        if a.action=="plan":r=plan()
        elif a.action=="prepare":r=context(a.output)
        else:
            need(a.confirm_disposable_cpu_runner and a.confirm_public_base_evaluation_terms,"explicit evaluation approval required")
            r=audit(a.output,a.docker_socket,a.db,a.syft_archive,a.grype_archive)
        print(json.dumps(r,indent=2));return 0 if r.get("engineering_scan_passed",True) else 2
    except (OSError,ValueError,RuntimeError,KeyError,TypeError,subprocess.SubprocessError) as e:
        print("llama security repair blocked: "+str(e),file=sys.stderr);return 2
if __name__=="__main__":raise SystemExit(main())

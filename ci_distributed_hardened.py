"""Dedicated private CPU OCI repair of a pinned upstream Torch image.

Fix actual distro/local duplicate Python packages; never hide duplicates or
vulnerability matches. Fixed signed Ubuntu snapshot plus exact offline wheels.
No GPU, model, public push, production or commercial authorization.
"""
import argparse,hashlib,json,os,platform,re,shutil,subprocess,sys,tempfile
from pathlib import Path
from ci_engine_image_audit import need,write_json,disk_free
from gpu_image_delivery import sha,norm,parse_exact,verify_wheels
from gpu_image_lab import run,local_env,scanner,check_db,check_scan,verify_preloaded_base,IMAGE_ID
from ci_image_audit import verify_hosted_binding
from distributed_apt_guard import PURGE, ALLOWED
from serving_image import read_json

ROOT=Path(__file__).resolve().parent
BASE="pytorch/pytorch@sha256:1262abc856a428933c0477b4be87079173a0b087b7691c47fcb396b7b5775c56"
CONFIG="sha256:00a378a42c3234d9f70fe71bdf91869535059fd3126880d39ffdf6ee5fcad7c3"
SNAPSHOT="https://snapshot.ubuntu.com/ubuntu/20261226T000000Z/"
MIN_BYTES=35*1024**3
NOTICES=("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md")
APP={"distributed_runtime.py","rdma_fabric.py","rdma_link_test.py",*NOTICES}
SUPPORT={"distributed_apt_guard.py","requirements-distributed-repair.lock"}
SOURCE={"Dockerfile",*APP,*SUPPORT}
LOCK={"pip":{"version":"26.3.1","sha256":"5a08f47025d7d2502ca1434017098ba9ad26ab253cbfde8065aa4accc0d22afb","file":"pip-26.3.1-py3-none-any.whl"},"setuptools":{"version":"84.1.0","sha256":"5231689c6ac8156cd155cfb98c3fd6fb252c3e7e9bd3d78b64d3c55f132624c9","file":"setuptools-84.1.0-py3-none-any.whl"}}
LOCK.update({'pillow': {'version': '13.0.0', 'sha256': '42d63be3af4f9b951b199b0a9d23365d37ab14687e6d77b74940432c8515c4ca', 'file': 'pillow-13.0.0-cp312-cp312-manylinux_2_27_x86_64.manylinux_2_28_x86_64.whl'}, 'dnspython': {'version': '2.9.2', 'sha256': 'af15f7d385a6ae2fb35a796fde2138004c8c42c7389090e2addc83e3b3340fd8', 'file': 'dnspython-2.9.2-py3-none-any.whl'}, 'certifi': {'version': '2026.10.18', 'sha256': '73191c47aaa79da394e8fee2dbc2ec827432cab56311122c9e47abf79e390f62', 'file': 'certifi-2026.10.18-py3-none-any.whl'}, 'filelock': {'version': '4.6.1', 'sha256': '0f1ee9110f1af1516e3261b747b6b0e37329f441130399837c305e1d1344a091', 'file': 'filelock-4.6.1-py3-none-any.whl'}, 'uv': {'version': '0.13.4', 'sha256': '05e4332791b4d55b6dde8695b7fa6079b26991519f44760887c5dfbd5ca4fe53', 'file': 'uv-0.13.4-py3-none-manylinux_2_17_x86_64.manylinux2014_x86_64.whl'}})
SECURITY_PREVIOUS={'pillow': '12.3.0', 'dnspython': '2.8.0', 'certifi': '2026.7.22', 'filelock': '4.0.6', 'uv': '0.12.20'}
DUPLICATES={"pip":{"24.0","26.2.1"},"setuptools":{"68.1.2","81.0.0"},"wheel":{"0.42.0","0.48.0"}}
DISTRO={"pip":"24.0","setuptools":"68.1.2","wheel":"0.42.0"}
SIZE_LIMIT=128*1024*1024

def plan():
    return {"scope":"PRIVATE_DISTRIBUTED_SECURITY_REPAIR_PLAN_ONLY","base_image":BASE,"base_config":CONFIG,"compressed_bytes":3966895780,"upstream_release":"2.14.1","cuda":"12.6","ubuntu_snapshot":SNAPSHOT,"minimum_free_bytes":MIN_BYTES,"expected_duplicate_versions":{n:sorted(v) for n,v in DUPLICATES.items()},"purge_required":sorted(PURGE),"purge_allowed":sorted(ALLOWED),"security_previous":SECURITY_PREVIOUS,"repair_wheels":LOCK,"image_built":False,"gpu_validated":False,"commercial_approval":False}

def source_for(n):return ROOT/"deploy/images/Dockerfile.distributed-hardened" if n=="Dockerfile" else ROOT/n

def check_lock():
    pins=parse_exact(ROOT/"requirements-distributed-repair.lock",set(LOCK))
    need(pins=={n:{k:v for k,v in p.items() if k!="file"} for n,p in LOCK.items()},"reviewed repair lock changed")

def verify_context(path,build_ready=False):
    p=Path(path);need(p.is_dir() and not p.is_symlink(),"invalid repair context");m=read_json(p/"manifest.json")
    need(set(m)=={"plan","files","build_ready"} and m["plan"]==plan() and type(m["build_ready"]) is bool,"repair manifest differs")
    need(not build_ready or m["build_ready"],"actual build requires verified wheelhouse")
    expected=SOURCE|({"wheelhouse/"+d["file"] for d in LOCK.values()} if m["build_ready"] else set())
    need(not any(x.is_symlink() for x in p.rglob("*")) and {x.relative_to(p).as_posix() for x in p.rglob("*") if x.is_file()}==expected|{"manifest.json"} and set(m["files"])==expected,"repair context inventory differs")
    check_lock()
    for f,h in m["files"].items():
        need(h==sha(p/f),"repair context file changed")
        if f in SOURCE:need(h==sha(source_for(f)),"unreviewed repair source")
    if m["build_ready"]:verify_wheels(p/"wheelhouse",LOCK)
    return m

def context(path,wheelhouse=None):
    p=Path(path);need(not p.exists() and not p.is_symlink(),"new repair context required");check_lock()
    if wheelhouse is not None:verify_wheels(wheelhouse,LOCK)
    p.mkdir(mode=0o700)
    try:
        for n in sorted(SOURCE):shutil.copyfile(source_for(n),p/n)
        if wheelhouse is not None:
            (p/"wheelhouse").mkdir()
            for d in LOCK.values():shutil.copyfile(Path(wheelhouse)/d["file"],p/"wheelhouse"/d["file"])
        write_json(p/"manifest.json",{"plan":plan(),"build_ready":wheelhouse is not None,"files":{x.relative_to(p).as_posix():sha(x) for x in p.rglob("*") if x.is_file()}})
        return verify_context(p,build_ready=wheelhouse is not None)
    except BaseException:shutil.rmtree(p);raise

# Do not silently deduplicate importlib.metadata entries. Origins allow proof
# that distro duplicates were actually removed rather than hidden in sys.path.
PROBE=r'''import hashlib,importlib.metadata as md,json,os,pathlib,platform,re,subprocess,sys
from pathlib import Path
final=sys.argv[1]=="final"
pk=[]
for d in md.distributions():
 n=d.metadata.get("Name");v=d.version
 if not n or not v:raise RuntimeError("invalid Python distribution metadata")
 p=Path(d._path).resolve()
 pk.append({"name":n,"version":v,"origin":str(p)})
raw=subprocess.check_output(["dpkg-query","-W","-f=${db:Status-Abbrev}\t${Package}\t${Version}\n"],text=True,timeout=30)
os_pk={}
for line in raw.splitlines():
 status,n,v=line.split("\t")
 if len(status)==3 and status[1]=="i" and status[2]==" ":
  if n in os_pk:raise RuntimeError("duplicate OS metadata")
  os_pk[n]=v
assert os.getuid()==1000 and not any(Path("/dev").glob("nvidia*"))
version=Path(md.distribution("torch").locate_file("torch/version.py"))
if not version.is_file() or version.stat().st_size>1048576:raise RuntimeError("static Torch metadata unavailable")
import ast
cuda=None
for n in ast.parse(version.read_text()).body:
 if isinstance(n,ast.Assign) and any(isinstance(x,ast.Name) and x.id=="cuda" for x in n.targets):cuda=ast.literal_eval(n.value)
 if isinstance(n,ast.AnnAssign) and isinstance(n.target,ast.Name) and n.target.id=="cuda":cuda=ast.literal_eval(n.value)
notices={};cpu=None
if final:
 notices={n:hashlib.sha256((Path("/app")/n).read_bytes()).hexdigest() for n in ("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md")}
 import torch
 import torch.distributed as dist
 import distributed_runtime,rdma_fabric,rdma_link_test
 marker=Path("/app/distributed-evaluation-only")
 assert marker.is_file() and not marker.is_symlink() and marker.stat().st_uid==0 and marker.stat().st_mode&0o222==0 and marker.read_text()=="PRIVATE_CPU_EVALUATION_ONLY\n"
 try:distributed_runtime.enforce_runtime_review()
 except ValueError:execution_blocked=True
 else:raise RuntimeError("evaluation-only runtime gate missing")
 torch.set_num_threads(1)
 # Native compiled availability is not actual NCCL/GPU exercise.
 assert torch.version.cuda==cuda and torch.backends.cuda.is_built() and not torch.cuda.is_available()
 assert dist.is_available() and dist.is_gloo_available() and dist.is_nccl_available()
 a=torch.tensor([[1,2],[3,4]],dtype=torch.int64,device="cpu")
 b=torch.tensor([[5,6],[7,8]],dtype=torch.int64,device="cpu")
 c=torch.mm(a,b)
 assert str(c.device)=="cpu" and c.tolist()==[[19,22],[43,50]]
 cpu={"torch_version":str(torch.__version__),"torch_cuda_build":True,"cuda_available":False,"distributed_available":True,"gloo_compiled":True,"nccl_compiled":True,"reference_matrix":c.tolist(),"gpu_execution":False,"evaluation_execution_blocked":execution_blocked}
print(json.dumps({"python":f"{sys.version_info.major}.{sys.version_info.minor}","machine":platform.machine(),"os":platform.system(),"uid":os.getuid(),"cuda":cuda,"packages":sorted(pk,key=lambda x:(x["name"].lower(),x["version"],x["origin"])),"os_packages":os_pk,"notices":notices,"cpu_reference":cpu,"gpu_validated":False}))
'''

def inventory(p):
    need(type(p) is dict and set(p)=={"python","machine","os","uid","cuda","packages","os_packages","notices","cpu_reference","gpu_validated"} and p["python"]=="3.12" and p["machine"]=="x86_64" and p["os"]=="Linux" and p["uid"]==1000 and p["cuda"]=="12.6" and p["gpu_validated"] is False,"unexpected runtime lane")
    need(type(p["os_packages"]) is dict and {"python3","python3.12","libpython3.12-stdlib"}<=p["os_packages"].keys() and all(type(k) is str and type(v) is str for k,v in p["os_packages"].items()),"complete Ubuntu Python OS inventory required")
    need(type(p["packages"]) is list and 0<len(p["packages"])<=10000,"missing Python inventory")
    pk={}
    for d in p["packages"]:
        need(type(d) is dict and set(d)=={"name","version","origin"} and all(type(v) is str and 0<len(v)<=2048 for v in d.values()),"invalid Python metadata")
        n=norm(d["name"]);need(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,127}",n) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.+!_-]{0,127}",d["version"]) and d["origin"].startswith("/"),"invalid Python metadata identity")
        pk.setdefault(n,[]).append(d)
    need("torch" in pk and len(pk["torch"])==1 and pk["torch"][0]["version"].split("+",1)[0]=="2.14.1","exact Torch release required")
    return pk

def validate_base(p):
    pk=inventory(p);dup={n:{x["version"] for x in v} for n,v in pk.items() if len(v)>1}
    need(dup==DUPLICATES and PURGE<=p["os_packages"].keys() and p["cpu_reference"] is None and p["notices"]=={},"base duplicate package footprint differs from actual failed audit")
    for n,v in DUPLICATES.items():
        d=pk[n];need(len(d)==2,"unexpected duplicate metadata count")
        sys=[x for x in d if x["origin"].startswith("/usr/lib/python3/dist-packages/")]
        local=[x for x in d if not x["origin"].startswith("/usr/lib/python3/dist-packages/")]
        need(len(sys)==len(local)==1 and sys[0]["version"]==DISTRO[n] and sys[0]["version"]!=local[0]["version"] and local[0]["origin"].startswith(("/usr/local/lib/","/opt/conda/")),"duplicate origin not the reviewed distro/local layering")
    for n,old in SECURITY_PREVIOUS.items():
        need(n in pk and len(pk[n])==1 and pk[n][0]["version"]==old and pk[n][0]["origin"].startswith("/usr/local/lib/"),"upstream vulnerable package identity drift")
    return pk

def validate_final(p,base):
    before=validate_base(base);pk=inventory(p)
    need(all(len(v)==1 for v in pk.values()) and not PURGE & p["os_packages"].keys(),"duplicate/redundant packages remain installed")
    need(set(base["os_packages"])-set(p["os_packages"])<=ALLOWED,"unapproved OS package removed")
    versions={n:v[0]["version"] for n,v in pk.items()}
    for n,d in LOCK.items():need(versions.get(n)==d["version"],"repair wheel version mismatch")
    need(versions.get("wheel")=="0.48.0" and versions["torch"]==before["torch"][0]["version"],"local wheel/Torch version changed unexpectedly")
    need(all(pk[n][0]["origin"].startswith(("/usr/local/lib/","/opt/conda/")) for n in set(DUPLICATES)|set(LOCK)),"repaired tool metadata is not local")
    # No unrelated local Python package drift, loss or newly introduced package.
    stable={n:v[0]["version"] for n,v in before.items() if n not in set(DUPLICATES)|set(LOCK) and not v[0]["origin"].startswith("/usr/lib/python3/dist-packages/")}
    need(all(versions.get(n)==v for n,v in stable.items()),"upstream local Python runtime changed beyond approved repair")
    before_local={n for n,ds in before.items() if any(not x["origin"].startswith("/usr/lib/python3/dist-packages/") for x in ds)}
    final_local={n for n,ds in pk.items() if not ds[0]["origin"].startswith("/usr/lib/python3/dist-packages/")}
    need(before_local==final_local,"unexpected local Python package addition/removal")
    need(p["notices"]=={n:sha(ROOT/n) for n in NOTICES},"project notice files missing")
    expected={"torch_version":versions["torch"],"torch_cuda_build":True,"cuda_available":False,"distributed_available":True,"gloo_compiled":True,"nccl_compiled":True,"reference_matrix":[[19,22],[43,50]],"gpu_execution":False,"evaluation_execution_blocked":True}
    need(p["cpu_reference"]==expected,"native CPU reference or compiled backend check failed")
    return versions

def docker_probe(docker,env,iid,final):
    cmd=[*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--read-only","--tmpfs","/tmp:rw,noexec,nosuid,size=128m","--user","1000:1000","--env","NVIDIA_VISIBLE_DEVICES=void","--env","CUDA_VISIBLE_DEVICES=","--env","HOME=/tmp","--env","PYTHONDONTWRITEBYTECODE=1","--entrypoint","python3",iid,"-c",PROBE,"final" if final else "base"]
    return json.loads(run(cmd,env,180))

def fetch_wheels(path,env):
    """Download only locked small public wheels; no dependencies/sdists."""
    p=Path(path);p.mkdir(mode=0o700)
    e={**env,"PIP_CONFIG_FILE":"/dev/null","PIP_DISABLE_PIP_VERSION_CHECK":"1","PIP_NO_CACHE_DIR":"1"}
    run([sys.executable,"-m","pip","download","--index-url","https://pypi.org/simple","--no-cache-dir","--no-deps","--only-binary=:all:","--require-hashes","-r",str(ROOT/"requirements-distributed-repair.lock"),"--dest",str(p)],e,180)
    need(all(x.stat().st_size<=(20 if x.name.startswith("uv-") else 8)*1024*1024 for x in p.iterdir()),"unexpected repair wheel size")
    verify_wheels(p,LOCK);return p

def scan_cleanup(out,context_dir,docker,env,iid,info,root,enabled):
    need(type(info.get("Size")) is int and info["Size"]>0,"actual OCI size unavailable")
    if enabled:
        need(os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("RUNNER_ENVIRONMENT")=="github-hosted","only approved disposable GitHub-hosted cleanup")
        temp=Path(os.environ["RUNNER_TEMP"]).resolve(strict=True);c=Path(context_dir).resolve(strict=True)
        need(temp in c.parents and c.name=="context" and c.parent.name.startswith("gf-distributed-repair."),"owned disposable context required")
        before=disk_free(root)
        # Keep final image and evidence. No image/system/volume prune.
        run([*docker,"builder","prune","--all","--force"],env,180)
        i=json.loads(run([*docker,"image","inspect",iid],env,30))[0]
        need(i["Id"]==iid,"final OCI image lost during cache cleanup")
    else:before=disk_free(root)
    free={str(x):disk_free(x) for x in (root,out,"/tmp")}
    required=2*info["Size"]+4*1024**3
    write_json(Path(out)/"disk-gate.json",{"scope":"DISTRIBUTED_OCI_SCAN_DISK_PREFLIGHT","cleanup_performed":enabled,"free_before_cleanup":before,"free_bytes":free,"required_bytes":required,"passed":all(v>=required for v in free.values())})
    need(all(v>=required for v in free.values()),"insufficient scanner disk; no scanner started")

def audited_build(docker,env,ctx,tag,hash_value,out):
    # Record bounded private error details instead of only a generic wrapper
    # failure. No model or secrets are presented to the build.
    cmd=[*docker,"build","--progress=plain","--pull=false","--platform=linux/amd64","--no-cache","--build-arg","BASE_IMAGE="+BASE,"--build-arg","CONTEXT_SHA256="+hash_value,"--tag",tag,str(ctx)]
    proc=subprocess.run(cmd,env=env,capture_output=True,timeout=1200)
    raw=proc.stdout+proc.stderr
    write_json(out/"build-log.json",{"exit_code":proc.returncode,"tail":raw[-131072:].decode("utf-8","replace"),"truncated":len(raw)>131072})
    need(proc.returncode==0,"actual distributed Docker build failed; see private build-log.json")

def audit(out,socket,db,syft_archive,grype_archive,cleanup=False):
    need(platform.system()=="Linux" and platform.machine()=="x86_64","Linux/amd64 CPU only")
    out=Path(out);need(not out.exists() and not out.is_symlink(),"new private evidence directory required");out.mkdir(mode=0o700);write_json(out/"plan.json",plan())
    parent=None
    if cleanup:
        need(os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("RUNNER_ENVIRONMENT")=="github-hosted","disposable hosted cleanup requires GitHub environment")
        parent=Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="gf-distributed-repair.",dir=parent) as d:
        home=Path(d);(home/"docker").mkdir();env=local_env(home,socket,db);docker=["docker","--host",env["DOCKER_HOST"]]
        root=run([*docker,"info","--format","{{.DockerRootDir}}"],env,30).decode().strip()
        need(Path(root).is_absolute(),"local Docker storage root required")
        free={str(x):disk_free(x) for x in (out,root)}
        write_json(out/"preflight.json",{"free_bytes":free,"required":MIN_BYTES});need(all(x>=MIN_BYTES for x in free.values()),"insufficient disk, no base pull")
        run([*docker,"pull","--platform=linux/amd64",BASE],env,1200)
        info=json.loads(run([*docker,"image","inspect",BASE],env,30))[0];baseid=verify_preloaded_base(BASE,info);need(baseid==CONFIG,"upstream config differs")
        base=docker_probe(docker,env,baseid,False);validate_base(base);write_json(out/"base-inventory.json",base)
        wheels=fetch_wheels(home/"wheels",env);ctx=home/"context";m=context(ctx,wheels);before=sha(ctx/"manifest.json")
        tag="gpu-fabric-local:distributed-repaired-"+before[:12]
        need(tag not in run([*docker,"image","ls","--filter","reference="+tag,"--format","{{.Repository}}:{{.Tag}}"],env,30).decode().splitlines(),"fresh image tag required")
        audited_build(docker,env,ctx,tag,before,out)
        need(verify_context(ctx,True)==m and sha(ctx/"manifest.json")==before,"reviewed context changed")
        raw=run([*docker,"image","inspect",tag],env,30);(out/"image-inspect.json").write_bytes(raw);i=json.loads(raw)[0];iid=i["Id"];cfg=i["Config"]
        need(IMAGE_ID.fullmatch(iid) and i["Os"]=="linux" and i["Architecture"]=="amd64" and cfg["User"]=="1000:1000" and cfg["Entrypoint"]==["python3","/app/distributed_runtime.py"] and cfg["Labels"]["gpu-fabric.context-sha256"]==before and cfg["Labels"]["gpu-fabric.evaluation-only"]=="true","built OCI identity differs")
        final=docker_probe(docker,env,iid,True);versions=validate_final(final,base);write_json(out/"runtime-inventory.json",final)
        sc=home/"syft.yaml";sc.write_text("{}\n");gc=home/"grype.yaml";gc.write_text("ignore: []\nonly-fixed: false\n")
        syft=scanner(syft_archive,"syft",home);grype=scanner(grype_archive,"grype",home)
        status=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));check_db(status)
        scan_cleanup(out,ctx,docker,env,iid,i,root,cleanup)
        sp=(out/"image.syft.json").resolve();cp=(out/"image.cdx.json").resolve()
        run([syft,"-c",str(sc),"docker:"+iid,"-o","syft-json="+str(sp),"-o","cyclonedx-json="+str(cp)],env)
        need(all(x.is_file() and 0<x.stat().st_size<=SIZE_LIMIT for x in (sp,cp)),"missing or oversized native scanner outputs")
        scan=run([grype,"-c",str(gc),"sbom:"+str(sp),"-o","json"],env);(out/"image.grype.json").write_bytes(scan)
        after=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));need(status.get("built")==after.get("built") and status.get("schemaVersion")==after.get("schemaVersion"),"advisory DB changed")
        write_json(out/"db.json",after);native,cdx,grype_obj=map(json.loads,(sp.read_bytes(),cp.read_bytes(),scan))
        report=check_scan(native,cdx,grype_obj,after,iid,{"packages":versions},os_runtime_inventory=final["os_packages"])
        report.update(verify_hosted_binding(native,cdx,grype_obj,after,iid))
        report.update(scope="PRIVATE_CPU_DISTRIBUTED_SECURITY_REPAIR",base_image=BASE,base_config=CONFIG,ubuntu_snapshot=SNAPSHOT,context_sha256=before,image_built=True,nonroot_probe_verified=True,cpu_reference=final["cpu_reference"],duplicates_removed=True,gpu_execution_verified=False,nccl_collective_executed=False,commercial_approval=False,model_execution=False,evidence_sha256={x.name:sha(x) for x in out.iterdir()})
        write_json(out/"summary.json",report);return report

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=("plan","prepare","run"))
    for n in ("output","db","syft-archive","grype-archive","wheelhouse"):p.add_argument("--"+n)
    p.add_argument("--docker-socket",default="/var/run/docker.sock");p.add_argument("--confirm-disposable-cpu-runner",action="store_true");p.add_argument("--confirm-public-base-evaluation-terms",action="store_true");p.add_argument("--confirm-disposable-hosted-cleanup",action="store_true")
    a=p.parse_args()
    try:
        if a.action=="plan":r=plan()
        elif a.action=="prepare":r=context(a.output,a.wheelhouse)
        else:
            need(a.confirm_disposable_cpu_runner and a.confirm_public_base_evaluation_terms,"explicit disposable CPU and upstream terms approval required")
            r=audit(a.output,a.docker_socket,a.db,a.syft_archive,a.grype_archive,a.confirm_disposable_hosted_cleanup)
        print(json.dumps(r,indent=2));return 0 if r.get("engineering_scan_passed",True) else 2
    except (OSError,ValueError,RuntimeError,KeyError,TypeError,subprocess.SubprocessError) as e:
        print("distributed security repair blocked: "+str(e),file=sys.stderr);return 2
if __name__=="__main__":raise SystemExit(main())

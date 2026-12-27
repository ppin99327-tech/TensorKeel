"""Private CPU-only OCI audit for exact upstream engine evaluation bases.

No models, GPU, remote builder, registry push or production authorization.
Requires an explicit disposable CPU runner and operator terms review.
"""
import argparse, hashlib, json, os, platform, re, shutil, stat, subprocess, sys, tempfile
from pathlib import Path
from serving_image import SCHEMA, validate_runtime, prepare, verify_context, read_json
from gpu_image_lab import check_scan, check_db, scanner, run, local_env, IMAGE_ID, verify_preloaded_base
from gpu_image_delivery import sha, norm, CUDA_NOBLE_BASE
from ci_image_audit import verify_hosted_binding, qualify_inventory

ROOT=Path(__file__).resolve().parent
GIB=1024**3
# Exact official public amd64 manifest identities derived from registry metadata,
# not mutable latest tags; sizes are compressed layer sums. Config IDs known
# when fetched; others verified via Docker digest on pull and then recorded.
MATRIX={
 "vllm":{"repo":"vllm/vllm-openai","tag":"v0.36.0","manifest":"c2e25b009b8319d13555ef770547208444d6d5d8ab6eed6ef407871863a32ec1","index":"690e6f539ad5745f0637f6eb0aff180733778e80c3a15fbed66952b131456aa2","config":"380b6a69931187a6cd7f35f5b522ea5bd11e5e2076aa68219f9f199ad7698fe9","compressed_bytes":10151030484,"release":"0.36.0","cuda":"13.2","source":"https://github.com/vllm-project/vllm/releases/tag/v0.36.0","revision":"v0.36.0"},
 "sglang":{"repo":"lmsysorg/sglang-runtime","tag":"v1.0.1","manifest":"a16ff533a5371d52e283766f4aac59e6b63c745fb61faec87f8ea0a0c3821c90","index":"43509c40e4e6b1de68149faf3edeb44698bc00e3b28b95ff3f6be9cef89efb82","config":"98177bef0bcf2b9623abdb87115fb5ece1fad8ffd4f3047aacfe4890b7ab1a09","compressed_bytes":15712444773,"release":"1.0.1","cuda":"13.4","source":"https://github.com/sgl-project/sglang/releases/tag/v1.0.1","revision":"v1.0.1"},
 "llama_cpp":{"repo":"ghcr.io/ggml-org/llama.cpp","tag":"full-cuda-b13642","manifest":"de22b0c5e170ffb8ba7b039fa5c0edad5c6b5aadd1dd780475299cf4624f0f38","index":"83d2ebf386193e988489e18bd530ddb5fe5c4cec9910567c0210b870913e455d","config":"c0a30fe1d41d925a21b55d0c0e34d0aace98460eeaf4bd777939bce17b07cb75","compressed_bytes":3735243969,"release":"b13642","cuda":"12.8","source":"https://github.com/ggml-org/llama.cpp/releases/tag/b13642","revision":"b580dc116e822c85138c7dfcfc396ec60645cb23"},
 "distributed":{"repo":"pytorch/pytorch","tag":"2.14.1-cuda12.6-cudnn9-runtime","manifest":"1262abc856a428933c0477b4be87079173a0b087b7691c47fcb396b7b5775c56","index":"1262abc856a428933c0477b4be87079173a0b087b7691c47fcb396b7b5775c56","config":None,"compressed_bytes":3966895780,"release":"2.14.1","cuda":"12.6","source":"https://hub.docker.com/r/pytorch/pytorch/tags?name=2.14.1-cuda12.6-cudnn9-runtime","revision":"2.14.1"}
}
NOTICES=("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md")
DIST_APP={"distributed_runtime.py","rdma_fabric.py","rdma_link_test.py",*NOTICES}
# Never import torch/engine or run model/llama binary in CPU probe. Read static
# torch/version.py AST when present and hash the pinned llama binary.
PROBE=r'''import ast,hashlib,importlib.metadata as m,json,os,pathlib,platform,re,sys
e=sys.argv[1];final=sys.argv[2]=="1"
packages={}
conflicts={}
for d in m.distributions():
 n=d.metadata.get("Name");v=d.version
 if n and v:
  k=re.sub(r"[-_.]+","-",n).lower()
  if k in packages and packages[k]!=v:conflicts.setdefault(k,set()).update((packages[k],v))
  packages[k]=v
if conflicts:raise RuntimeError("duplicate different Python versions: "+json.dumps({n:sorted(v) for n,v in sorted(conflicts.items())[:50]},sort_keys=True))
cuda=None;binary=None
if e=="llama_cpp":
 p=pathlib.Path("/app/llama-server")
 if not p.is_file() or not os.access(p,os.X_OK):raise RuntimeError("missing llama binary")
 with p.open("rb") as f:
  h=hashlib.sha256()
  for b in iter(lambda:f.read(1048576),b""):h.update(b)
 binary=h.hexdigest()
 cuda=".".join(os.environ.get("CUDA_VERSION","").split(".")[:2])
else:
 p=pathlib.Path(m.distribution("torch").locate_file("torch/version.py"))
 if not p.is_file() or p.stat().st_size>1048576:raise RuntimeError("torch static runtime metadata unavailable")
 for n in ast.parse(p.read_text()).body:
  if isinstance(n,ast.Assign) and any(isinstance(x,ast.Name) and x.id=="cuda" for x in n.targets):cuda=ast.literal_eval(n.value)
  if isinstance(n,ast.AnnAssign) and isinstance(n.target,ast.Name) and n.target.id=="cuda":cuda=ast.literal_eval(n.value)
notices={}
if final:
 for n in ("LICENSE","NOTICE","THIRD_PARTY_NOTICES.md"):notices[n]=hashlib.sha256((pathlib.Path("/app")/n).read_bytes()).hexdigest()
assert not pathlib.Path("/dev/nvidiactl").exists() and not pathlib.Path("/dev/nvidia0").exists()
print(json.dumps({"scope":"CPU_METADATA_ONLY_NO_ENGINE_IMPORT","python":f"{sys.version_info.major}.{sys.version_info.minor}","os":platform.system(),"machine":platform.machine(),"packages":[{"name":k,"version":v} for k,v in sorted(packages.items())],"cuda":cuda,"binary_sha256":binary,"notices":notices,"gpu_validated":False}))
'''
def need(ok,message):
    if not ok:raise ValueError(message)
def base_ref(name):
    m=MATRIX[name];return m["repo"]+"@sha256:"+m["manifest"]
def required_bytes(name):return max(35*GIB,4*MATRIX[name]["compressed_bytes"]+8*GIB)
def plan(name):
    return {"scope":"IMMUTABLE_PUBLIC_EVALUATION_PLAN_ONLY","engine":name,**MATRIX[name],"base_image":base_ref(name),"platform":"linux/amd64","minimum_free_bytes":required_bytes(name),"image_built":False,"commercial_approval":False,"gpu_validated":False,"model_execution":False,"registry_metadata_observed":"2026-12-27","config_digest_verified_on_pull":False}
def check_space(name,paths,free):
    result={str(p):free(p) for p in paths};need(all(type(v) is int and v>=required_bytes(name) for v in result.values()),"insufficient free disk for reviewed engine build; no pull attempted")
    return result
def buildkite_disk_free(path):
    # Hosted Buildkite jobs are themselves containers; the daemon's root
    # directory is not mounted in the job. Read the filesystem capacity from
    # a nonprivileged disposable child on the very same local overlay daemon.
    # Do not mount host directories or lower the original space gate.
    org=os.getenv("GF_BUILDKITE_EXPECTED_ORG")
    pipeline=os.getenv("GF_BUILDKITE_EXPECTED_PIPELINE")
    repo=os.getenv("GF_BUILDKITE_EXPECTED_REPO")
    need(org and pipeline and repo and os.getenv("GF_BUILDKITE_DISPOSABLE_DOCKER_DF")=="1" and os.getenv("BUILDKITE")=="true"
         and os.getenv("BUILDKITE_ORGANIZATION_SLUG")==org
         and os.getenv("BUILDKITE_PIPELINE_SLUG")==pipeline
         and os.getenv("BUILDKITE_REPO")==repo,
         "disposable Buildkite private runner scope not verified")
    docker=["docker","--host","unix:///var/run/docker.sock"]
    need(stat.S_ISSOCK(Path("/var/run/docker.sock").stat().st_mode),"local Docker socket required")
    rd=subprocess.check_output([*docker,"info","--format","{{.DockerRootDir}}\n{{.Driver}}"],text=True,timeout=30).strip().splitlines()
    need(len(rd)==2 and rd[0]==str(path) and rd[1] in {"overlay2","overlayfs"},"Docker backing filesystem differs from reviewed local overlay")
    info=json.loads(subprocess.check_output([*docker,"image","inspect",CUDA_NOBLE_BASE],text=True,timeout=30))[0]
    print(json.dumps({"docker_storage_driver":rd[1],"probe_local_image_id":info.get("Id"),"expected_probe_manifest":CUDA_NOBLE_BASE.rsplit("@",1)[1]}),flush=True)
    iid=verify_preloaded_base(CUDA_NOBLE_BASE,info,manifest_identity=rd[1]=="overlayfs")
    raw=subprocess.check_output([*docker,"run","--pull=never","--rm","--network=none","--read-only","--cap-drop=ALL",
                                 "--security-opt=no-new-privileges","--user","1000:1000","--entrypoint","/bin/df",
                                 iid,"-PB1","/"],text=True,timeout=30).splitlines()
    fields=raw[-1].split()
    need(len(fields)==6 and fields[0]=="overlay" and fields[-1]=="/" and fields[3].isdigit(),"could not verify child overlay backing free bytes")
    return int(fields[3])
def disk_free(path):
    try:return shutil.disk_usage(path).free
    except (PermissionError,FileNotFoundError):
        if os.getenv("GF_BUILDKITE_DISPOSABLE_DOCKER_DF")=="1":
            return buildkite_disk_free(path)
        need(os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("RUNNER_ENVIRONMENT")=="github-hosted","cannot inspect local Docker root disk")
        out=subprocess.check_output(["sudo","-n","df","-PB1",str(path)],text=True,timeout=10).splitlines()[-1].split()
        return int(out[3])
def validate_probe(name,p):
    need(type(p) is dict and set(p)=={"scope","python","os","machine","packages","cuda","binary_sha256","notices","gpu_validated"} and p["scope"]=="CPU_METADATA_ONLY_NO_ENGINE_IMPORT" and p["gpu_validated"] is False and p["os"]=="Linux" and p["machine"]=="x86_64" and p["python"] in ("3.10","3.11","3.12","3.13","3.14"),"invalid CPU metadata probe")
    need(p["cuda"]==MATRIX[name]["cuda"],"CUDA static package metadata differs from selected evaluation lane")
    need(type(p["packages"]) is list and 0<len(p["packages"])<=10000,"missing bounded Python inventory")
    packages={}
    for d in p["packages"]:
        need(type(d) is dict and set(d)=={"name","version"} and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}",d["name"]) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.+!_-]{0,127}",d["version"]),"invalid installed metadata")
        k=norm(d["name"]);need(k not in packages,"duplicate Python inventory");packages[k]=d["version"]
    if name=="llama_cpp":need(type(p["binary_sha256"]) is str and re.fullmatch(r"[0-9a-f]{64}",p["binary_sha256"]),"llama binary hash required")
    else:
        needed={"torch"} if name=="distributed" else {"torch","transformers",name}
        need(needed<=set(packages) and p["binary_sha256"] is None,"engine packages missing")
        engine="torch" if name=="distributed" else name
        need(packages[engine].split("+",1)[0]==MATRIX[name]["release"],"engine release version differs from selected public tag")
    return packages
def runtime_spec(name,p):
    pk=validate_probe(name,p);m=MATRIX[name]
    need(name!="distributed","distributed runner has a separate context")
    # Family minimum and exact package identity are not hardware compatibility.
    # Evaluation image is hard blocked from inference startup until independently
    # reviewed and rebuilt with a non-evaluation review reference.
    return validate_runtime({"schema":SCHEMA,"engine":name,"base_image":base_ref(name),"python":p["python"],"cuda":p["cuda"],"minimum_driver":"525.60.13" if p["cuda"].startswith("12.") else "580.0","compute_capabilities":["8.0","8.9","9.0"],"packages":{} if name=="llama_cpp" else {k:pk[k] for k in (name,"torch","transformers")},"engine_binary":"/app/llama-server" if name=="llama_cpp" else None,"engine_binary_sha256":p["binary_sha256"],"engine_revision":m["revision"],"review_reference":"evaluation-only:"+m["manifest"],"mode":"generate"})
def write_json(path,j):Path(path).write_text(json.dumps(j,sort_keys=True,indent=2)+"\n")
def verify_dist(ctx):
    p=Path(ctx);d=read_json(p/"build-manifest.json")
    files={"Dockerfile",*DIST_APP}
    need(d.get("schema")=="gf-distributed-evaluation-context-v1" and d.get("base_image")==base_ref("distributed") and d.get("torch_version","").split("+",1)[0]==MATRIX["distributed"]["release"] and d.get("cuda")==MATRIX["distributed"]["cuda"],"distributed context identity mismatch")
    need(set(d["files"])==files and not any(x.is_symlink() for x in p.rglob("*")) and {x.relative_to(p).as_posix() for x in p.rglob("*") if x.is_file()}==files|{"build-manifest.json"},"nonminimal distributed context")
    for f,h in d["files"].items():
        src=ROOT/"deploy/images/Dockerfile.distributed" if f=="Dockerfile" else ROOT/f
        need(h==sha(p/f)==sha(src),"distributed context source changed")
    return d
def prepare_eval(name,p,out):
    out=Path(out);pk=validate_probe(name,p)
    need(not out.exists() and not out.is_symlink(),"new context required")
    if name!="distributed":
        with tempfile.TemporaryDirectory(prefix="gf-engine-spec-") as t:
            spec=Path(t)/"runtime.json";write_json(spec,runtime_spec(name,p));prepare(spec,out)
        return verify_context(out)
    out.mkdir(mode=0o700)
    try:
        for f in DIST_APP:shutil.copyfile(ROOT/f,out/f)
        shutil.copyfile(ROOT/"deploy/images/Dockerfile.distributed",out/"Dockerfile")
        write_json(out/"build-manifest.json",{"schema":"gf-distributed-evaluation-context-v1","base_image":base_ref(name),"torch_version":pk["torch"],"cuda":p["cuda"],"files":{f.name:sha(f) for f in out.iterdir()}})
        return verify_dist(out)
    except BaseException:shutil.rmtree(out);raise
def inspect_base(info,name,*,manifest_identity=False):
    m=MATRIX[name];verify_preloaded_base(base_ref(name),info,manifest_identity=manifest_identity)
    if m["config"]:
        # Exact upstream manifest already cryptographically binds its config;
        # accept this identity only on independently verified containerd store.
        need(info["Id"]=="sha256:"+m["config"] or (manifest_identity and info["Id"]=="sha256:"+m["manifest"]),"public registry config digest differs")
    return info["Id"]
def cpu_probe(docker,env,name,image,final=False):
    cmd=[*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--read-only","--tmpfs","/tmp:rw,noexec,nosuid,size=64m","--user","1000:1000","--env","NVIDIA_VISIBLE_DEVICES=void","--env","CUDA_VISIBLE_DEVICES=","--env","HOME=/tmp","--env","PYTHONDONTWRITEBYTECODE=1","--entrypoint","python3",image,"-c",PROBE,name,"1" if final else "0"]
    p=json.loads(run(cmd,env,120));validate_probe(name,p);return p
def audit(name,out,socket,db,syft_archive,grype_archive,allow_pull=False):
    need(platform.system()=="Linux" and platform.machine()=="x86_64","Linux/amd64 CPU runner only")
    out=Path(out);need(not out.exists() and not out.is_symlink(),"new private evidence dir required")
    out.mkdir(mode=0o700);write_json(out/"metadata.json",plan(name))
    with tempfile.TemporaryDirectory(prefix="gf-engine-audit-") as d:
        home=Path(d);(home/"docker").mkdir()
        env=local_env(home,socket,db);docker=["docker","--host",env["DOCKER_HOST"]]
        dockroot=run([*docker,"info","--format","{{.DockerRootDir}}"],env,30).decode().strip()
        need(Path(dockroot).is_absolute(),"local Docker root path required")
        try:space=check_space(name,[out,dockroot],disk_free)
        except ValueError:
            write_json(out/"summary.json",{**plan(name),"scope":"DISK_PREFLIGHT_BLOCKED","free_bytes":{str(x):disk_free(x) for x in (out,dockroot)}});raise
        if allow_pull:run([*docker,"pull","--platform=linux/amd64",base_ref(name)],env,1200)
        base=json.loads(run([*docker,"image","inspect",base_ref(name)],env,30))[0]
        driver=run([*docker,"info","--format","{{.Driver}}"],env,30).decode().strip()
        baseid=inspect_base(base,name,manifest_identity=driver=="overlayfs")
        config_matches=MATRIX[name]["config"] is not None and baseid=="sha256:"+MATRIX[name]["config"]
        manifest_matches=driver=="overlayfs" and baseid=="sha256:"+MATRIX[name]["manifest"]
        base_evidence={"base_image_local_id":baseid,"base_image_id_kind":"immutable_manifest" if manifest_matches else "config_or_local_id",
                       "base_image_config_id":baseid if config_matches else None,
                       "base_config_digest_matches_registry":config_matches,
                       "base_manifest_identity_verified":manifest_matches,
                       "docker_storage_driver":driver}
        print(json.dumps({"engine":name,**base_evidence,"pinned_manifest":MATRIX[name]["manifest"],"pinned_config":MATRIX[name]["config"]}),flush=True)
        observed=cpu_probe(docker,env,name,baseid);write_json(out/"metadata.json",{"plan":plan(name),**base_evidence,"free_bytes":space,"observed":observed})
        context=home/"context";cfg=prepare_eval(name,observed,context);before=sha(context/"build-manifest.json")
        tag="gpu-fabric-local:engine-"+name.replace("_","-")+"-"+before[:12]
        existing=run([*docker,"image","ls","--filter","reference="+tag,"--format","{{.Repository}}:{{.Tag}}"],env,30).decode().splitlines()
        need(tag not in existing,"local target tag already exists")
        args=["--build-arg","BASE_IMAGE="+base_ref(name),"--build-arg","CONTEXT_SHA256="+before]
        if name=="distributed":args+=["--build-arg","TORCH_VERSION="+cfg["torch_version"]]
        # Retain strictly local image, never invoke original engine entrypoint.
        run([*docker,"build","--network=none","--pull=false","--platform=linux/amd64","--no-cache",*args,"--label","gpu-fabric.evaluation-only=true","--tag",tag,str(context)],env,1200)
        need(sha(context/"build-manifest.json")==before,"build context changed")
        (verify_dist if name=="distributed" else verify_context)(context)
        raw=run([*docker,"image","inspect",tag],env,30);(out/"image-inspect.json").write_bytes(raw)
        info=json.loads(raw)[0];id=info["Id"];conf=info["Config"];labels=conf.get("Labels") or {}
        entry=["python3","/app/distributed_runtime.py"] if name=="distributed" else ["python3","/app/serving_image.py","run"]
        need(IMAGE_ID.fullmatch(id) and info["Os"]=="linux" and info["Architecture"]=="amd64" and conf["User"]=="1000:1000" and conf["Entrypoint"]==entry and labels.get("gpu-fabric.context-sha256")==before and labels.get("gpu-fabric.evaluation-only")=="true","built image identity differs from reviewed context")
        final=cpu_probe(docker,env,name,id,True)
        need(final["packages"]==observed["packages"] and final["cuda"]==observed["cuda"] and final["binary_sha256"]==observed["binary_sha256"] and final["notices"]=={n:sha(ROOT/n) for n in NOTICES},"built runtime metadata or notices changed")
        write_json(out/"metadata.json",{"plan":plan(name),**base_evidence,"free_bytes":space,"observed":observed,"built":final,"context_manifest_sha256":before,"local_image_id":id})
        sc=home/"syft.yaml";sc.write_text("{}\n");gc=home/"grype.yaml";gc.write_text("ignore: []\nonly-fixed: false\n")
        syft=scanner(syft_archive,"syft",home);grype=scanner(grype_archive,"grype",home)
        status=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));check_db(status)
        sbom=run([syft,"-c",str(sc),"docker:"+id,"-o","syft-json"],env)
        cdx=run([syft,"-c",str(sc),"docker:"+id,"-o","cyclonedx-json"],env)
        (out/"image.syft.json").write_bytes(sbom);(out/"image.cdx.json").write_bytes(cdx)
        scan=run([grype,"-c",str(gc),"sbom:"+str((out/"image.syft.json").resolve()),"-o","json"],env);(out/"image.grype.json").write_bytes(scan)
        after=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));need(status.get("built")==after.get("built") and status.get("schemaVersion")==after.get("schemaVersion"),"advisory DB changed")
        write_json(out/"db.json",after)
        ns,cs,gs=map(json.loads,(sbom,cdx,scan))
        report=qualify_inventory(ns,cs,gs,after,id,final["packages"]);report.update(verify_hosted_binding(ns,cs,gs,after,id))
        report.update(scope="PRIVATE_CPU_ENGINE_OCI_SCAN",engine=name,base_image=base_ref(name),**base_evidence,local_tag=tag,image_built=True,context_manifest_sha256=before,model_execution=False,engine_started=False,gpu_execution_verified=False,commercial_approval=False,public_redistribution_authorized=False,original_notices_verified=True,evidence_sha256={x.name:sha(x) for x in out.iterdir()})
        write_json(out/"summary.json",report);return report
def main():
    p=argparse.ArgumentParser(description=__doc__);q=p.add_subparsers(dest="action",required=True)
    for action in ("plan","prepare","run"):
        a=q.add_parser(action);a.add_argument("--engine",choices=sorted(MATRIX),required=True)
        if action=="prepare":a.add_argument("--observed",required=True);a.add_argument("--output",required=True)
        if action=="run":
            a.add_argument("--evidence",required=True);a.add_argument("--docker-socket",default="/var/run/docker.sock")
            for k in ("db","syft-archive","grype-archive"):a.add_argument("--"+k,required=True)
            for k in ("confirm-disposable-cpu-runner","confirm-public-base-evaluation-terms","allow-pull"):a.add_argument("--"+k,action="store_true")
    a=p.parse_args()
    try:
        if a.action=="plan":r=plan(a.engine)
        elif a.action=="prepare":
            prepare_eval(a.engine,read_json(a.observed),a.output);r={"scope":"OFFLINE_EVALUATION_CONTEXT_ONLY","image_built":False,"gpu_validated":False,"commercial_approval":False}
        else:
            need(a.confirm_disposable_cpu_runner and a.confirm_public_base_evaluation_terms,"explicit local CPU evaluation and upstream terms approval required")
            r=audit(a.engine,a.evidence,a.docker_socket,a.db,a.syft_archive,a.grype_archive,a.allow_pull)
        print(json.dumps(r,indent=2));return 0 if r.get("engineering_scan_passed",True) else 2
    except (OSError,ValueError,RuntimeError,KeyError,TypeError,subprocess.SubprocessError) as e:
        print("engine OCI audit blocked: "+str(e),file=sys.stderr);return 2
if __name__=="__main__":raise SystemExit(main())

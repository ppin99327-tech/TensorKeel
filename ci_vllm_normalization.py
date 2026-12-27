"""Private CPU-only exact vLLM apt normalization diagnostic and optional complete OCI scan.

This lane cannot pass the release dependency gate. Exit 2 after successful
diagnostic, 1 for an execution/integrity error; raw evidence stays local.
"""
import argparse,collections,hashlib,json,os,platform,shutil,subprocess,tempfile
from pathlib import Path
from ci_engine_image_audit import check_space,disk_free,inspect_base,MATRIX
from ci_image_audit import verify_hosted_binding
from gpu_image_lab import run,local_env,scanner,check_db,check_scan,IMAGE_ID
from vllm_apt_guard import BASE,CONFIG,need,validate_before,validate_after,classify_check
ROOT=Path(__file__).resolve().parent
def sha(p):
    with Path(p).open("rb") as stream:return hashlib.file_digest(stream,"sha256").hexdigest()
def save(p,obj):Path(p).write_text(json.dumps(obj,indent=2)+"\n")
def capture_diagnostic_build(args,env,out,timeout=1200):
    """Retain both public-base BuildKit streams on a failed validation."""
    paths=[out/"build.stdout",out/"build.stderr"]
    try:
        with paths[0].open("xb") as stdout,paths[1].open("xb") as stderr:
            p=subprocess.run(args,env=env,stdout=stdout,stderr=stderr,timeout=timeout)
    finally:
        need(all(x.is_file() and x.stat().st_size<=16*1024*1024 for x in paths),"build log exceeds evidence bound")
    markers=("VLLM_DUPLICATE_HEADER ","VLLM_DUPLICATE_GROUP ","VLLM_DUPLICATE_END ","VLLM_NONROOT_DIAGNOSTIC ")
    records=[]
    for path in paths:
        for line in path.read_text(encoding="utf-8",errors="replace").splitlines():
            for marker in markers:
                j=line.find(marker)
                if j>=0:
                    raw=line[j+len(marker):]
                    try:obj=json.loads(raw)
                    except ValueError:continue
                    records.append({"marker":marker.strip(),"record":obj})
                    break
    save(out/"duplicate-inventory.json",records)
    if p.returncode:
        print(json.dumps({"build_exit_code":p.returncode,"duplicate_records":len(records),"build_logs_preserved":True}),flush=True)
        for entry in records:print(entry["marker"]+" "+json.dumps(entry["record"],sort_keys=True),flush=True)
        raise ValueError("diagnostic OCI build failed; raw output and duplicate inventory retained")
def audit(a):
    need(platform.system()=="Linux" and platform.machine()=="x86_64","local Linux/amd64 CPU runner required")
    out=Path(a.output);need(not out.exists() and not out.is_symlink(),"new private evidence output required");out.mkdir(mode=0o700)
    summary={"scope":"VLLM_NORMALIZATION_DIAGNOSTIC_ONLY","production_ready":False,"engineering_gate_passed":False,"strict_dependency_gate_passed":False,"gpu_execution":False,"model_executed":False,"image_built":False,"scan_completed":False}
    save(out/"summary.json",summary)
    with tempfile.TemporaryDirectory(prefix="gf-vllm-normalization-") as d:
        home=Path(d);(home/"docker").mkdir()
        env=local_env(home,a.docker_socket,a.db);docker=["docker","--host",env["DOCKER_HOST"]]
        root=run([*docker,"info","--format","{{.DockerRootDir}}"],env,30).decode().strip()
        space=check_space("vllm",[out,root,home],disk_free);save(out/"preflight.json",space)
        if a.allow_pull:run([*docker,"pull","--platform=linux/amd64",BASE],env,1200)
        base=json.loads(run([*docker,"image","inspect",BASE],env,30))[0]
        driver=run([*docker,"info","--format","{{.Driver}}"],env,30).decode().strip()
        iid=inspect_base(base,"vllm",manifest_identity=driver=="overlayfs")
        save(out/"base-inspect.json",base)
        context=home/"context";context.mkdir()
        for src,name in ((ROOT/"vllm_apt_guard.py","vllm_apt_guard.py"),(ROOT/"deploy/images/Dockerfile.vllm-normalization","Dockerfile")):shutil.copyfile(src,context/name)
        manifest={"base":BASE,"config":CONFIG,"files":{p.name:sha(p) for p in sorted(context.iterdir())}}
        save(context/"build-manifest.json",manifest);digest=sha(context/"build-manifest.json")
        tag="gpu-fabric-local:vllm-normalization-"+digest[:12]
        need(not run([*docker,"image","ls","--filter","reference="+tag,"--format","{{.Repository}}:{{.Tag}}"],env,30).strip(),"target diagnostic tag already exists")
        capture_diagnostic_build([*docker,"build","--progress=plain","--network=none","--pull=false","--platform=linux/amd64","--no-cache","--build-arg","CONTEXT_SHA256="+digest,"--tag",tag,str(context)],env,out)
        need(digest==sha(context/"build-manifest.json") and all(sha(context/n)==h for n,h in manifest["files"].items()),"build context changed")
        raw=run([*docker,"image","inspect",tag],env,30);(out/"image-inspect.json").write_bytes(raw);info=json.loads(raw)[0];iid=info["Id"];c=info["Config"];labels=c.get("Labels") or {}
        need(IMAGE_ID.fullmatch(iid) and info["Os"]=="linux" and info["Architecture"]=="amd64" and c["User"]=="1000:1000" and c["Entrypoint"]==["/bin/false"] and labels.get("gpu-fabric.context-sha256")==digest and labels.get("gpu-fabric.dependency-gate")=="blocked","diagnostic image binding failure")
        summary.update(image_built=True,local_image_id=iid,context_sha256=digest);save(out/"summary.json",summary)
        cmd=[*docker,"run","--pull=never","--rm","--network=none","--cap-drop=ALL","--security-opt=no-new-privileges","--read-only","--tmpfs","/tmp:rw,noexec,nosuid,size=64m","--user","1000:1000","--env","NVIDIA_VISIBLE_DEVICES=void","--env","CUDA_VISIBLE_DEVICES=","--entrypoint","python3",iid,"-c","import os, pathlib; assert os.getuid()!=0 and not list(pathlib.Path('/dev').glob('nvidia*')); print(pathlib.Path('/vllm-normalization-evidence/report.json').read_text())"]
        raw=run(cmd,env,120);(out/"normalization.json").write_bytes(raw);r=json.loads(raw)
        need(r["base"]==BASE and r["config"]==CONFIG and not r["engineering_gate_passed"],"unexpected diagnostic report")
        validate_before(r["python_before"]);validate_after(r["python_before"],r["python_after"],r["native_before"],r["native_after"])
        p=r["pip_check"];checked=classify_check(p["exit_code"],p["raw_stdout"]);need(checked["matches_exact_upstream_conflicts"] and not checked["strict_dependency_gate_passed"],"strict dependency failure evidence differs")
        summary.update(apt_ownership_normalization_verified=True,pip_check_exit_code=p["exit_code"]);save(out/"summary.json",summary)
        # Full scans need enough space for image extraction, raw files and scanner
        # temporaries. Do not quietly lower budget or prune global caches.
        required=2*info["Size"]+4*1024**3
        actual={str(p):disk_free(p) for p in (out,root,home)}
        save(out/"scan-preflight.json",{"required_each":required,"free":actual})
        if any(v<required for v in actual.values()):
            summary["scan_blocker"]="insufficient conservative extraction space";save(out/"summary.json",summary);return summary
        sc=home/"syft.yaml";sc.write_text("{}\n");gc=home/"grype.yaml";gc.write_text("ignore: []\nonly-fixed: false\n")
        syft=scanner(a.syft_archive,"syft",home);grype=scanner(a.grype_archive,"grype",home)
        db=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));check_db(db)
        ns=out/"image.syft.json";cs=out/"image.cdx.json";gs=out/"image.grype.json"
        run([syft,"-c",str(sc),"docker:"+iid,"-o","syft-json="+str(ns.resolve()),"-o","cyclonedx-json="+str(cs.resolve())],env)
        gs.write_bytes(run([grype,"-c",str(gc),"sbom:"+str(ns.resolve()),"-o","json"],env))
        after=json.loads(run([grype,"-c",str(gc),"db","status","-o","json"],env,60));save(out/"db.json",after);need(db["built"]==after["built"] and db["schemaVersion"]==after["schemaVersion"],"scanner DB changed")
        native,cdx,grype_json=[json.loads(x.read_bytes()) for x in (ns,cs,gs)]
        summary.update(raw_scans_preserved=True,evidence_sha256={p.name:sha(p) for p in (ns,cs,gs,out/"db.json",out/"normalization.json")});save(out/"summary.json",summary)
        report=check_scan(native,cdx,grype_json,after,iid,{"packages":{v["name"]:v["version"] for v in r["python_after"]}})
        report.update(verify_hosted_binding(native,cdx,grype_json,after,iid))
        installed={(x.get("name"),x.get("version")) for x in native["artifacts"] if x.get("type")=="deb"}
        need(all((n.split(":")[0],v) in installed for n,v in r["native_after"].items()),"native package omitted from SBOM")
        summary.update(scan_completed=True,scan_report=report)
        # Do not equate scan findings with dependency qualification even if zero.
        save(out/"summary.json",summary);return summary
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",required=True);p.add_argument("--docker-socket",default="/var/run/docker.sock")
    for k in ("db","syft-archive","grype-archive"):p.add_argument("--"+k,required=True)
    for k in ("confirm-disposable-cpu-runner","confirm-public-base-evaluation-terms","allow-pull"):p.add_argument("--"+k,action="store_true")
    a=p.parse_args()
    if not(a.confirm_disposable_cpu_runner and a.confirm_public_base_evaluation_terms):p.error("explicit CPU-only evaluation approval flags required")
    try:print(json.dumps(audit(a),indent=2));return 2
    except (ValueError,OSError,RuntimeError,KeyError) as e:
        print("diagnostic blocked:",e);return 1
if __name__=="__main__":raise SystemExit(main())

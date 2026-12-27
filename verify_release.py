"""Verify a generated private source ZIP, optionally run clean-extracted checks."""
import argparse,ast,hashlib,io,json,os,re,stat,subprocess,sys,tempfile,zipfile
from pathlib import Path,PurePosixPath
MAX_UNCOMPRESSED=128*1024*1024
MAX_ENTRIES=4096
PORTABLE=re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*")
HASH=re.compile(r"[0-9a-f]{64}")
def unique_object(pairs):
    value={}
    for k,v in pairs:
        if k in value:raise ValueError("duplicate manifest key")
        value[k]=v
    return value
def validate(archive):
    with zipfile.ZipFile(archive) as z:
        infos=z.infolist();names=[i.filename for i in infos]
        if not infos or len(infos)>MAX_ENTRIES or len(names)!=len(set(n.casefold() for n in names)):raise ValueError("empty, duplicate or excessive ZIP entries")
        if sum(i.file_size for i in infos)>MAX_UNCOMPRESSED:raise ValueError("archive size cap exceeded")
        roots=set();files=set(names);folded={n.casefold() for n in names}
        for i in infos:
            p=PurePosixPath(i.filename)
            mode=stat.S_IFMT(i.external_attr>>16)
            if (not PORTABLE.fullmatch(i.filename) or len(p.parts)<2
                or any(x in (".","..") or x.endswith(".") for x in i.filename.split("/"))
                or i.is_dir() or mode not in (0,stat.S_IFREG)
                or i.flag_bits&1 or i.compress_type not in (zipfile.ZIP_STORED,zipfile.ZIP_DEFLATED)):
                raise ValueError("unsafe or unsupported ZIP entry")
            if any(str(parent).casefold() in folded for parent in p.parents):
                raise ValueError("ZIP file/directory conflict")
            roots.add(p.parts[0])
        if len(roots)!=1:raise ValueError("one project root required")
        root=roots.pop()+"/";manifest_name=root+"source-checksums.json"
        if manifest_name not in files or z.getinfo(manifest_name).file_size>1024*1024:raise ValueError("missing or excessive manifest")
        manifest=json.loads(z.read(manifest_name),object_pairs_hook=unique_object)
        if type(manifest) is not dict or not manifest or any(type(p) is not str or type(d) is not str or not HASH.fullmatch(d) or p=="source-checksums.json" for p,d in manifest.items()):raise ValueError("invalid checksum manifest")
        expected={root+p for p in manifest}|{manifest_name}
        if expected!=files:raise ValueError("manifest coverage mismatch")
        for p,digest in manifest.items():
            if hashlib.sha256(z.read(root+p)).hexdigest()!=digest:raise ValueError("checksum mismatch")
        return root,len(manifest)
def docker_source_check(root):
    local={f.stem for f in root.glob("*.py")}
    results=[]
    for docker in sorted(root.glob("Dockerfile*")):
        copied=set()
        for line in docker.read_text().splitlines():
            if line.startswith("COPY "):
                # Cross-stage copy is intentional only for the reviewed PG-only
                # final filesystem. Local COPY source closure is still verified.
                if line == "COPY --from=builder / /" and docker.name=="Dockerfile.pg-only":
                    continue
                for f in line.split()[1:-1]:
                    if f.startswith("--"):raise ValueError("unreviewed Docker COPY option: "+f)
                    if not (root/f).is_file():raise ValueError("missing Docker COPY input: "+f)
                    copied.add(f)
        py={Path(p).stem for p in copied if p.endswith(".py")}
        for path in sorted(p for p in copied if p.endswith(".py")):
            name=Path(path).stem
            tree=ast.parse((root/path).read_text())
            imports=set()
            for node in ast.walk(tree):
                if isinstance(node,ast.Import):imports|={a.name.split(".")[0] for a in node.names}
                if isinstance(node,ast.ImportFrom) and node.module:imports.add(node.module.split(".")[0])
            missing=imports&local-py
            if missing:raise ValueError(f"{docker.name}: {name} missing local imports {missing}")
        results.append({"dockerfile":docker.name,"copied_files":len(copied),"static_local_imports_complete":True})
    return results
def clean_extract(archive,work_dir=None):
    # Bind validation and extraction to one bounded immutable byte snapshot.
    with open(archive,"rb") as f:blob=f.read(MAX_UNCOMPRESSED+1)
    if len(blob)>MAX_UNCOMPRESSED:raise ValueError("compressed archive size cap exceeded")
    snapshot=io.BytesIO(blob)
    root,n=validate(snapshot);result={"archive_sha_manifest_files":n,"manifest_coverage_complete":True,"archive_sha256":hashlib.sha256(blob).hexdigest()}
    with tempfile.TemporaryDirectory(prefix="gf-release-verify-",dir=work_dir) as tmp:
        with zipfile.ZipFile(snapshot) as z:z.extractall(tmp)
        p=Path(tmp)/root
        result["dockerfile_copy_static_checks"]=docker_source_check(p)
        env={**os.environ,"PYTHONDONTWRITEBYTECODE":"1"}
        # Explicitly avoid testing against any ambient database credentials.
        env.pop("GPU_FABRIC_TEST_PG_DSN",None)
        def run(args,timeout=60):
            r=subprocess.run(args,cwd=p,env=env,capture_output=True,text=True,timeout=timeout)
            if r.returncode:raise RuntimeError("clean release check failed: "+str(args[0])+"\n"+r.stderr[-2000:])
            return r.stdout
        spec=json.loads(run([sys.executable,"api_contract.py"]));assert spec==json.loads((p/"openapi.json").read_text())
        r=json.loads(run([sys.executable,"quickstart.py"],timeout=60));assert r["result"]==[[19,22],[43,50]] and r["idempotency_verified"]
        result.update({"api_contract_matches":True,"actual_clean_extracted_cpu_quickstart":r,"ui_test":run(["node","ui/test_ui.js"]).strip(),"scope":"safe ZIP validation, extracted source CPU HTTP processes and static Docker COPY checks; no real container image build"})
    return result
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("archive",type=Path);p.add_argument("--confirm-execute-trusted-release",action="store_true");p.add_argument("--work-dir");a=p.parse_args()
    if a.confirm_execute_trusted_release:r=clean_extract(a.archive.resolve(),a.work_dir)
    else:root,n=validate(a.archive);r={"manifest_files":n,"checksum_and_coverage_verified":True}
    print(json.dumps(r,indent=2))

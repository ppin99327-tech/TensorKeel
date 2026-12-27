"""Exact upstream vLLM 0.36.0 apt ownership normalization, diagnostic ONLY.

Do not rewrite wheel metadata, change CUDA libraries or suppress pip-check.
No model or GPU work. All local Python distribution identities preserved.
"""
import argparse,collections,hashlib,importlib.metadata as md,json,os,pathlib,re,site,subprocess,sys
BASE="vllm/vllm-openai@sha256:c2e25b009b8319d13555ef770547208444d6d5d8ab6eed6ef407871863a32ec1"
CONFIG="sha256:380b6a69931187a6cd7f35f5b522ea5bd11e5e2076aa68219f9f199ad7698fe9"
PURGE=frozenset(("python3-cryptography","python3-jwt","python3-launchpadlib","python3-lazr.restfulclient","python3-oauthlib","python3-software-properties","software-properties-common"))
TARGETS={"cryptography":("41.0.7","50.0.1","python3-cryptography"),"pyjwt":("2.7.0","2.15.1","python3-jwt")}
EXACT_PATHS={
    "cryptography":{"/usr/local/lib/python3.14/dist-packages/cryptography-50.0.1.dist-info","/usr/lib/python3/dist-packages/cryptography-41.0.7.dist-info","/usr/lib/python3/dist-packages/cryptography.egg-info"},
    "pyjwt":{"/usr/local/lib/python3.14/dist-packages/pyjwt-2.15.1.dist-info","/usr/lib/python3/dist-packages/PyJWT-2.7.0.dist-info"},
}
NATIVE_TARGETS={"python3-cryptography":"41.0.7-4ubuntu0.4","python3-jwt":"2.7.0-1ubuntu0.6"}
# Some removed apt reverse dependencies may have discoverable Python metadata.
# Only actual dpkg-owned metadata belonging to the exact purge set may vanish.
KNOWN_BACKEND={"vllm":"0.36.0","torch":"2.14.0+cu132","nvidia-nccl-cu13":"2.32.3","lmcache":"0.5.8","nixl":"1.5.2","opentelemetry-api":"1.45.2","opentelemetry-exporter-prometheus":"0.66b2"}
KNOWN_FAILURES={
    ("nixl","1.5.2","nixl-cu12"),
    ("lmcache","0.5.8","opentelemetry-api"),
    ("lmcache","0.5.8","opentelemetry-exporter-prometheus"),
    ("torch","2.14.0+cu132","nvidia-nccl-cu13"),
}
def need(ok,msg):
    if not ok:raise ValueError(msg)
def norm(n):return re.sub(r"[-_.]+","-",n).lower()
def run(args,timeout=120):
    return subprocess.run(args,text=True,capture_output=True,timeout=timeout,env={**os.environ,"LC_ALL":"C","DEBIAN_FRONTEND":"noninteractive","PIP_DISABLE_PIP_VERSION_CHECK":"1"})
def checked(args,timeout=120):
    p=run(args,timeout);need(p.returncode==0,"command failed: "+args[0]+": "+p.stderr[-4000:]);return p.stdout
def dpkg_inventory():
    raw=checked(["dpkg-query","-W","-f=${db:Status-Abbrev}\t${binary:Package}\t${Version}\n"])
    out={}
    for line in raw.splitlines():
        fields=line.split("\t");need(len(fields)==3,"invalid dpkg inventory")
        state,name,version=fields
        if len(state)==3 and state[1]=="i" and state[2]==" ":
            need(name not in out and name and version,"duplicate native package")
            out[name]=version
    return out
def owners(path):
    p=run(["dpkg-query","-S",path])
    if p.returncode:return []
    out=set()
    for line in p.stdout.splitlines():
        # dpkg-query may report several owners. Split only delimiter ': ' to
        # preserve architecture-qualified names.
        if ": " in line and line.partition(": ")[2]==path:
            out.update(n.strip().split(":")[0] for n in line.partition(": ")[0].split(","))
    return sorted(out)
def py_inventory():
    result=[]
    for d in md.distributions():
        name=norm(d.metadata.get("Name") or "");path=pathlib.Path(d._path)
        need(name and d.version and path.is_absolute(),"ambiguous Python distribution")
        paths=[str(x) for x in (path/"METADATA",path/"PKG-INFO",path) if x.exists()]
        owned=sorted({n for p in paths for n in owners(p)}) if str(path).startswith("/usr/lib/python3/dist-packages/") or name in TARGETS else []
        fingerprints={}
        for file in (path/"METADATA",path/"PKG-INFO",path/"RECORD",path/"INSTALLER",path):
            if file.is_file():
                need(file.stat().st_size<=64*1024*1024,"metadata identity exceeds bounded size")
                with file.open("rb") as stream:fingerprints[file.name]=hashlib.file_digest(stream,"sha256").hexdigest()
        result.append({"name":name,"version":d.version,"path":str(path),"owners":owned,"installer":(d.read_text("INSTALLER") or "").strip(),"record":(path/"RECORD").is_file(),"metadata_sha256":fingerprints})
    return sorted(result,key=lambda r:(r["name"],r["version"],r["path"]))
def emit_inventory_diagnostic(rows,label):
    """Bounded raw metadata evidence before validation; no package changes."""
    groups=collections.defaultdict(list)
    for r in rows:groups[r["name"]].append(r)
    duplicated={n:entries for n,entries in groups.items() if len(entries)>1}
    # Exact records remain separate, even at the same version or physical path.
    # A repeated sys.path entry is not proof of two distinct installations.
    header={"scope":"VLLM_PRE_PURGE_DUPLICATE_INVENTORY","label":label,"uid":os.getuid(),
            "python":sys.version.split()[0],"executable":sys.executable,"sys_path":sys.path,
            "user_site_enabled":site.ENABLE_USER_SITE,"user_site":site.getusersitepackages(),
            "total_metadata_records":len(rows),"duplicate_groups":len(duplicated),
            "expected_groups":sorted(TARGETS),"observed_groups":sorted(duplicated),
            "production_ready":False,"purge_has_not_started":True}
    print("VLLM_DUPLICATE_HEADER "+json.dumps(header,sort_keys=True),flush=True)
    need(len(duplicated)<=200 and all(len(v)<=32 for v in duplicated.values()),"duplicate inventory exceeds diagnostic group bound")
    emitted=0
    for n,entries in sorted(duplicated.items()):
        records=[]
        for r in entries:
            # Recheck ownership including non-system paths for every duplicate,
            # rather than relying on the narrow normalization inventory.
            path=pathlib.Path(r["path"]);paths=[str(x) for x in (path/"METADATA",path/"PKG-INFO",path) if x.exists()]
            actual=sorted({owner for x in paths for owner in owners(x)})
            records.append({**r,"diagnostic_dpkg_owners":actual,"canonical_path":str(path.resolve())})
        raw=json.dumps({"label":label,"name":n,"same_version":len({r["version"] for r in entries})==1,
                        "distinct_canonical_paths":len({r["canonical_path"] for r in records}),"records":records},sort_keys=True)
        emitted+=len(raw.encode("utf-8"))
        need(emitted<=256*1024,"duplicate inventory exceeds diagnostic byte bound")
        print("VLLM_DUPLICATE_GROUP "+raw,flush=True)
    print("VLLM_DUPLICATE_END "+json.dumps({"label":label,"groups_emitted":len(duplicated),"bytes":emitted}),flush=True)
def compare_nonroot_diagnostic():
    # Match Buildkite #5's nonroot UID/GID and temporary HOME. No GPU, imports
    # of installed packages, apt changes, or network. Keep inherited Python
    # path settings to expose rather than hide potential root/user divergence.
    env={**os.environ,"HOME":"/tmp","PYTHONDONTWRITEBYTECODE":"1","NVIDIA_VISIBLE_DEVICES":"void","CUDA_VISIBLE_DEVICES":""}
    try:
        p=subprocess.run([sys.executable,str(pathlib.Path(__file__).resolve()),"--inventory-only"],env=env,
                         user=1000,group=1000,extra_groups=[],stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                         text=True,timeout=240)
        raw=p.stdout
        need(len(raw.encode("utf-8"))<=512*1024 and len(p.stderr.encode("utf-8"))<=64*1024,"nonroot diagnostic output exceeds bound")
        print(raw,end="",flush=True)
        print("VLLM_NONROOT_DIAGNOSTIC "+json.dumps({"exit_code":p.returncode,"stderr":p.stderr}),flush=True)
    except (OSError,subprocess.TimeoutExpired,ValueError) as e:
        print("VLLM_NONROOT_DIAGNOSTIC "+json.dumps({"status":"unavailable","error":str(e)[:2000]}),flush=True)
def validate_before(rows):
    seen=set();groups=collections.defaultdict(list)
    for r in rows:
        key=(r["name"],r["version"],r["path"]);need(key not in seen,"duplicate path identity");seen.add(key);groups[r["name"]].append(r)
    duplicates={k for k,v in groups.items() if len(v)>1}
    need(duplicates==set(TARGETS),"unexpected duplicate Python distributions")
    for k,(old,new,owner) in TARGETS.items():
        vals=groups[k];distro=[r for r in vals if r["version"]==old];local=[r for r in vals if r["version"]==new]
        need(len(distro)==(2 if k=="cryptography" else 1) and len(local)==1 and len(vals)==len(distro)+1,"unexpected duplicate cardinality or versions")
        need({r["path"] for r in vals}==EXACT_PATHS[k],"unexpected distribution path")
        for entry in distro:
            need(entry["path"].startswith("/usr/lib/python3/dist-packages/") and entry["owners"]==[owner],"distro duplicate does not have exact apt ownership")
        if k=="cryptography":
            need({pathlib.Path(r["path"]).name for r in distro}=={"cryptography.egg-info","cryptography-41.0.7.dist-info"},"unexpected cryptography metadata locations")
        need(not local[0]["path"].startswith("/usr/lib/python3/dist-packages/") and not local[0]["owners"] and local[0]["installer"]=="uv" and local[0]["record"] is True,"local distribution identity not preserved")
    for k,v in KNOWN_BACKEND.items():need(len(groups[k])==1 and groups[k][0]["version"]==v,"unexpected pinned backend: "+k)
    return groups
def simulated_removals(raw):
    need(type(raw) is str and 0<len(raw)<=1024*1024,"bounded apt simulation required")
    found=set()
    for line in raw.splitlines():
        line=line.strip()
        if line.startswith(("Inst ","Conf ")):raise ValueError("purge simulation installs or configures another package")
        if line.startswith(("Purg ","Remv ")):
            m=re.match(r"^(?:Purg|Remv) ([a-z0-9][a-z0-9+.-]*(?::[a-z0-9_-]+)?)(?:\s|$)",line)
            need(m is not None,"unrecognized apt operation")
            n=m.group(1).split(":")[0]
            need(n in PURGE and n not in found,"unreviewed or duplicate apt removal");found.add(n)
    need(found==PURGE,"apt removal differs from pinned seven-package simulation")
    return found
def validate_after(before,after,native_before,native_after):
    allowed_native={name for name in native_before if name.split(":")[0] in PURGE}
    need({n.split(":")[0] for n in allowed_native}==PURGE,"native pre-inventory does not contain approved packages")
    need(native_after=={n:v for n,v in native_before.items() if n not in allowed_native},"native inventory drift beyond exact purge")
    expected=[r for r in before if not(r["path"].startswith("/usr/lib/python3/dist-packages/") and r["owners"] and set(r["owners"])<=PURGE)]
    need(after==expected,"unexpected Python package/path/version/ownership drift after purge")
    names=collections.Counter(r["name"] for r in after);need(all(v==1 for v in names.values()),"duplicate Python metadata remains")
def classify_check(code,raw):
    """Never recategorize a failed pip check as a release pass."""
    need(type(raw) is str and len(raw)<=65536,"bounded raw pip check required")
    found=set();unknown=[]
    for line in raw.splitlines():
        m=re.match(r"^(\S+) (\S+) (?:has requirement |requires |has requirement, |requires, )(\S+)",line)
        if m:
            k,v,dep=m.groups();m2=re.match(r"^([A-Za-z0-9_.-]+)",dep)
            if m2:
                key=(norm(k),v,norm(m2.group(1)))
                if key in KNOWN_FAILURES and key not in found:
                    expected={
                        ("nixl","1.5.2","nixl-cu12"):("not installed",),
                        ("lmcache","0.5.8","opentelemetry-api"):("<=1.40.0","1.45.2"),
                        ("lmcache","0.5.8","opentelemetry-exporter-prometheus"):("<=0.61b0","0.66b2"),
                        ("torch","2.14.0+cu132","nvidia-nccl-cu13"):("==2.30.7","2.32.3"),
                    }[key]
                    if all(t in line for t in expected):found.add(key);continue
        if line.strip():unknown.append(line)
    expected=(code!=0 and found==KNOWN_FAILURES and not unknown)
    return {"exit_code":code,"raw_stdout":raw,"known_conflicts":[list(x) for x in sorted(found)],"unknown_lines":unknown,"matches_exact_upstream_conflicts":expected,"strict_dependency_gate_passed":code==0}
def normalize(output):
    need(os.getuid()==0 and sys.version.split()[0]=="3.14.11","exact root CPU build environment required")
    b=py_inventory();emit_inventory_diagnostic(b,"build-root");compare_nonroot_diagnostic();validate_before(b);native=dpkg_inventory()
    need(all([v for n,v in native.items() if n.split(":")[0]==target]==[version] for target,version in NATIVE_TARGETS.items()),"unexpected distro target package version")
    apt=["apt-get","-o","APT::Get::AutomaticRemove=false","-o","APT::Get::AllowUnauthenticated=false","--no-download"]
    sim=checked([*apt,"-s","purge",*sorted(PURGE)],90);simulated_removals(sim)
    checked([*apt,"-y","purge",*sorted(PURGE)],180)
    a=py_inventory();na=dpkg_inventory();validate_after(b,a,native,na)
    # Raw check is retained even when the four official intentional conflicts remain.
    p=run([sys.executable,"-m","pip","check"],90);check=classify_check(p.returncode,p.stdout)
    report={"scope":"EXACT_PINNED_VLLM_APT_NORMALIZATION_DIAGNOSTIC_ONLY","base":BASE,"config":CONFIG,
            "native_before":native,"native_after":na,"python_before":b,"python_after":a,"apt_simulation":sim,"pip_check":{**check,"raw_stderr":p.stderr},
            "production_ready":False,"engineering_gate_passed":False,"gpu_execution":False,"model_executed":False}
    pathlib.Path(output).write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps({"scope":report["scope"],"apt_simulation":sim,"pip_check":report["pip_check"],"engineering_gate_passed":False}),flush=True)
    # A new unexpected discrepancy must stop this diagnostic rather than turn
    # into a permissive allowlist. Failure is written in full first.
    need(check["matches_exact_upstream_conflicts"] and not p.stderr.strip(),"unexpected dependency-check result; read preserved report")
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("output",nargs="?");p.add_argument("--inventory-only",action="store_true");a=p.parse_args()
    if a.inventory_only:
        need(a.output is None,"inventory-only takes no output path")
        emit_inventory_diagnostic(py_inventory(),"nonroot-comparison")
    else:
        need(a.output is not None,"normalization output path required");normalize(a.output)
if __name__=="__main__":main()

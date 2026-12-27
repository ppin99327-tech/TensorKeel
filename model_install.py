"""Operator-curated, local immutable model installation (no downloads/execution).

Linux/POSIX local filesystem only. Both configured roots must be owned/managed
by a trusted operator; HTTP callers supply stage IDs, never filesystem paths.
"""
import argparse,contextlib,datetime,fcntl,hashlib,json,math,os,re,secrets,shutil,stat,struct
from pathlib import Path,PurePosixPath
from urllib.parse import urlsplit
from model_manifest import verify as verify_manifest

ID=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
HEX=re.compile(r"[0-9a-f]{64}")
COMMIT=re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
SAFEFILE=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
JSON_MAX=64*1024*1024
HEADER_MAX=16*1024*1024
MAX_FILES=4096
MAX_TENSORS=500_000
MAX_METADATA_BYTES=256*1024*1024
MAX_BYTES=2*1024**4
CHUNK=4*1024*1024
DTYPES={"F64":8,"F32":4,"F16":2,"BF16":2,"I64":8,"I32":4,"I16":2,"I8":1,"U64":8,"U32":4,"U16":2,"U8":1,"BOOL":1,"F8_E4M3":1,"F8_E5M2":1,"F8_E8M0":1}
TOKEN_FILES={"tokenizer.json","tokenizer_config.json","special_tokens_map.json","added_tokens.json","vocab.json","merges.txt","tokenizer.model","spiece.model","sentencepiece.bpe.model"}
ROOT_META={"config.json","generation_config.json","model.safetensors.index.json","README.md","NOTICE","NOTICE.txt"}
WEIGHT=re.compile(r"model(?:-[0-9]{5}-of-[0-9]{5})?\.safetensors")

def require(ok,message):
    if not ok:raise ValueError(message)
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()
def sha(data):return hashlib.sha256(data).hexdigest()
def pairs(items):
    out={}
    for k,v in items:
        require(k not in out,"duplicate JSON key")
        out[k]=v
    return out
def strict_json(data):
    try:return json.loads(data,object_pairs_hook=pairs,parse_constant=lambda _:(_ for _ in ()).throw(ValueError("invalid JSON constant")))
    except (UnicodeError,RecursionError,OverflowError) as e:raise ValueError("invalid bounded JSON") from e
def field_string(x,n=256):
    return type(x) is str and 1<=len(x)<=n and all(ord(c)>=32 and ord(c)!=127 for c in x)
def int_range(v,a,b):return type(v) is int and a<=v<=b
def checked_id(x):require(type(x) is str and ID.fullmatch(x),"invalid staging/profile ID");return x
def checked_hash(x):require(type(x) is str and HEX.fullmatch(x),"invalid SHA-256 identifier");return x
def relative(x):
    require(field_string(x,256) and "\\" not in x,"invalid relative model path")
    p=PurePosixPath(x)
    require(not p.is_absolute() and ".." not in p.parts and p.as_posix()==x and all(SAFEFILE.fullmatch(k) for k in p.parts),"invalid relative model path")
    return p
@contextlib.contextmanager
def directory(path):
    """Open each absolute component without following symlinks."""
    p=Path(path)
    require(p.is_absolute() and ".." not in p.parts and str(p)!="/","explicit absolute non-root directory required")
    fd=os.open("/",os.O_RDONLY|os.O_DIRECTORY)
    try:
        for part in p.parts[1:]:
            new=os.open(part,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd);os.close(fd);fd=new
        yield fd
    finally:os.close(fd)
@contextlib.contextmanager
def child_dir(parent,name):
    fd=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=parent)
    try:yield fd
    finally:os.close(fd)
@contextlib.contextmanager
def regular(parent,name):
    # Nonblocking prevents an attacker swapping a FIFO in while open races.
    fd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=parent)
    try:
        before=os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink==1,"only single-link regular files accepted")
        f=os.fdopen(fd,"rb",closefd=False)
        try:
            yield f,before
            after=os.fstat(fd)
            require((before.st_ino,before.st_dev,before.st_size,before.st_mtime_ns,before.st_ctime_ns)==(after.st_ino,after.st_dev,after.st_size,after.st_mtime_ns,after.st_ctime_ns),"staged file changed during inspection")
        finally:f.close()
    finally:os.close(fd)
def read_json(parent,name,max_bytes=JSON_MAX):
    with regular(parent,name) as (f,st):
        require(0<st.st_size<=max_bytes,"metadata file too large or empty")
        return strict_json(f.read(max_bytes+1))
def review_schema(d):
    require(type(d) is dict and set(d)=={"schema","source","license","runtime"} and d["schema"]=="gpu-fabric-model-review-v1","review metadata schema mismatch")
    source=d["source"];lic=d["license"];runtime=d["runtime"]
    require(type(source) is dict and set(source)=={"uri","revision"} and field_string(source["uri"],512) and type(source["revision"]) is str and COMMIT.fullmatch(source["revision"]),"source must identify an exact immutable revision")
    u=urlsplit(source["uri"])
    require(u.scheme=="https" and u.hostname and not(u.username or u.password or u.query or u.fragment) and u.path.startswith("/") and ".." not in PurePosixPath(u.path).parts,"source must be a credential-free HTTPS repository URI")
    require(type(lic) is dict and set(lic)=={"spdx","file","sha256","reviewed_by","reviewed_at","reference"},"reviewed license metadata required")
    require(field_string(lic["spdx"],128) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.+-]{0,127}",lic["spdx"]) and lic["spdx"].lower() not in ("unknown","none","unlicensed","noassertion") and field_string(lic["reviewed_by"],128) and field_string(lic["reference"],512),"explicit reviewed license identifier required")
    lf=relative(lic["file"])
    require(len(lf.parts)==1 and re.fullmatch(r"(?:LICENSE|COPYING)(?:[._-][A-Za-z0-9._-]+)?",str(lf),re.I),"license file must be explicit root LICENSE/COPYING material")
    checked_hash(lic["sha256"])
    require(type(lic["reviewed_at"]) is str and re.fullmatch(r"\d{4}-\d{2}-\d{2}",lic["reviewed_at"]),"review date must be ISO YYYY-MM-DD")
    require(datetime.date.fromisoformat(lic["reviewed_at"])<=datetime.date.today(),"review date is in the future")
    require(type(runtime) is dict and set(runtime)=={"profile","kv_bytes_per_token","max_context","tokenizer_subpath"},"model runtime contract required")
    checked_id(runtime["profile"]);require(runtime["profile"]!="matmul","reserved profile")
    require(int_range(runtime["kv_bytes_per_token"],1,2**30) and int_range(runtime["max_context"],128,16384),"invalid profiled context/KV estimates")
    relative(runtime["tokenizer_subpath"])
    return d

def reject_code(d):
    if isinstance(d,dict):
        for k,v in d.items():
            if k in ("auto_map","custom_pipelines","trust_remote_code") and v:raise ValueError("custom model/tokenizer code is not accepted")
            reject_code(v)
    elif isinstance(d,list):
        for v in d:reject_code(v)
def json_metadata(f,st):
    require(0<st.st_size<=JSON_MAX,"JSON metadata outside size bound")
    d=strict_json(f.read(JSON_MAX+1));require(type(d) is dict,"JSON metadata must be an object")
    reject_code(d);return d
def tensor_header(f,size):
    require(size>=8,"invalid safetensors file")
    raw=f.read(8);require(len(raw)==8,"truncated safetensors header");n=struct.unpack("<Q",raw)[0]
    require(2<=n<=HEADER_MAX and n<=size-8,"invalid safetensors header length")
    header=f.read(n);require(header[:1]==b"{","invalid safetensors JSON header")
    obj=strict_json(header);require(type(obj) is dict,"invalid safetensors header")
    tensors={};ranges=[];payload=size-8-n
    require(payload>0,"empty safetensors data")
    for name,item in obj.items():
        if name=="__metadata__":
            require(type(item) is dict and all(type(k) is str and type(v) is str for k,v in item.items()),"invalid safetensors metadata");continue
        require(field_string(name,512) and type(item) is dict and set(item)=={"dtype","shape","data_offsets"},"invalid tensor descriptor")
        typ=item["dtype"];shape=item["shape"];off=item["data_offsets"]
        require(type(typ) is str and typ in DTYPES and type(shape) is list and len(shape)<=64 and all(int_range(x,0,2**40) for x in shape),"unsupported tensor shape or dtype")
        require(type(off) is list and len(off)==2 and all(int_range(x,0,payload) for x in off) and off[0]<=off[1],"invalid tensor byte offsets")
        count=1
        for dim in shape:
            count*=dim
            require(count<=max(payload,1)*8,"tensor shape exceeds file size")
        require(off[1]-off[0]==count*DTYPES[typ],"tensor shape/dtype/offset mismatch")
        ranges.append((off[0],off[1]));tensors[name]=off[1]-off[0]
        require(len(tensors)<=MAX_TENSORS,"safetensors tensor count exceeds bound")
    require(bool(tensors),"empty safetensors tensor set")
    point=0
    for lo,hi in sorted(ranges):
        require(lo==point,"safetensors data has a gap or overlap")
        point=hi
    require(point==payload,"safetensors trailing bytes")
    return tensors

def verify_tokenizer(tok):
    require(type(tok) is dict and type(tok.get("model")) is dict,"valid standard fast tokenizer.json required")
    model=tok["model"];kind=model.get("type");vocab=model.get("vocab")
    require(kind in ("BPE","WordPiece","WordLevel","Unigram"),"unsupported fast tokenizer model")
    if kind=="Unigram":
        require(isinstance(vocab,list) and 1<=len(vocab)<=2_000_000,"invalid tokenizer vocabulary")
        require(all(isinstance(item,list) and len(item)==2 and type(item[0]) is str and type(item[1]) in (int,float) and math.isfinite(item[1]) for item in vocab),"invalid unigram tokens")
    else:
        require(type(vocab) is dict and 1<=len(vocab)<=2_000_000 and all(type(k) is str and int_range(v,0,2**31-1) for k,v in vocab.items()) and len(set(vocab.values()))==len(vocab),"invalid or duplicate tokenizer vocabulary IDs")
        if kind=="BPE":
            merges=model.get("merges")
            require(isinstance(merges,list) and len(merges)<=4_000_000 and all(type(x) is str or (type(x) is list and len(x)==2 and all(type(y) is str for y in x)) for x in merges),"invalid BPE merges")

def inspect_tree(fd,review,destination=None,readonly=False,allow_hf_cache=False):
    """Hash/copy the same verified open file descriptors; no weights loaded."""
    token=PurePosixPath(review["runtime"]["tokenizer_subpath"])
    license_file=review["license"]["file"]
    files={};metadata={};weights={};total=0;metadata_bytes=0;tensor_count=0
    # Only the tokenizer's exact ancestor path may create subdirectories.
    allowed_dirs={str(x) for x in [token,*token.parents] if str(x)!="."}
    def walk(folder,prefix=PurePosixPath(".")):
        nonlocal total,metadata_bytes,tensor_count
        if readonly:require(not os.fstat(folder).st_mode&0o222,"published model directory is writable")
        for name in sorted(os.listdir(folder)):
            if allow_hf_cache and prefix==PurePosixPath(".") and name==".cache":
                # The trusted hf CLI may have created this directory. Do not
                # follow, copy or read any cache file; reject links/specials.
                require(stat.S_ISDIR(os.stat(name,dir_fd=folder,follow_symlinks=False).st_mode),"invalid ignored cache")
                continue
            require(SAFEFILE.fullmatch(name),"unexpected hidden or invalid model filename")
            rel=prefix/name;key=rel.as_posix();st=os.stat(name,dir_fd=folder,follow_symlinks=False)
            if stat.S_ISDIR(st.st_mode):
                require(key in allowed_dirs,"unreviewed model directory")
                if destination is not None:(destination/key).mkdir(mode=0o700)
                with child_dir(folder,name) as dr:walk(dr,rel)
                continue
            require(stat.S_ISREG(st.st_mode),"symlinks and special files are forbidden")
            root_file=rel.parent==PurePosixPath(".")
            token_file=rel.parent==token and name in TOKEN_FILES
            weight=root_file and WEIGHT.fullmatch(name)
            require(key==license_file or (root_file and (name in ROOT_META or weight)) or token_file,"unsupported model file (code, pickle, script or unknown artifact)")
            with regular(folder,name) as (f,actual):
                require((st.st_dev,st.st_ino)==(actual.st_dev,actual.st_ino),"model file replaced during open")
                require(0<actual.st_size<=MAX_BYTES,"empty or oversized model file")
                if readonly:require(not actual.st_mode&0o222,"published model file is writable")
                if destination is not None:
                    v=os.statvfs(destination)
                    require(v.f_bavail*v.f_frsize>=actual.st_size+64*1024*1024,"insufficient local model-store disk space")
                if weight:
                    weights[key]=tensor_header(f,actual.st_size);tensor_count+=len(weights[key])
                    require(tensor_count<=MAX_TENSORS,"total model tensor count exceeds bound")
                elif key==license_file:
                    require(32<=actual.st_size<=2*1024*1024,"license text missing or outside size bound")
                    try:text=f.read(2*1024*1024).decode("utf-8")
                    except UnicodeError as e:raise ValueError("license file must contain UTF-8 text") from e
                    require(len(text.strip())>=32 and "\x00" not in text,"license file must contain substantive text")
                elif name.endswith(".json"):
                    metadata_bytes+=actual.st_size;require(metadata_bytes<=MAX_METADATA_BYTES,"total model metadata exceeds bound")
                    metadata[key]=json_metadata(f,actual)
                f.seek(0);digest=hashlib.sha256();n=0
                cm=(destination/key).open("xb") if destination is not None else contextlib.nullcontext(None)
                with cm as out:
                    while True:
                        block=f.read(CHUNK)
                        if not block:break
                        n+=len(block);require(n<=actual.st_size,"model file grew during read")
                        digest.update(block)
                        if out:out.write(block)
                    if out:out.flush();os.fsync(out.fileno())
                require(n==actual.st_size,"model file truncated during read")
                files[key]={"sha256":digest.hexdigest(),"bytes":n};total+=n
                require(len(files)<=MAX_FILES and total<=MAX_BYTES,"model inventory exceeds configured hard ceiling")
    walk(fd)
    require(license_file in files and files[license_file]["sha256"]==review["license"]["sha256"],"reviewed license bytes mismatch")
    conf=metadata.get("config.json")
    require(type(conf) is dict and type(conf.get("model_type")) is str and ID.fullmatch(conf["model_type"]),"model config requires standard model_type")
    arch=conf.get("architectures")
    require(type(arch) is list and 1<=len(arch)<=16 and all(type(a) is str and ID.fullmatch(a) for a in arch),"model config requires explicit architectures")
    ctx=conf.get("max_position_embeddings")
    if ctx is not None:require(type(ctx) is int and ctx>=review["runtime"]["max_context"],"reviewed context exceeds configured model limit")
    tokkey=(token/"tokenizer.json").as_posix();tok=metadata.get(tokkey)
    verify_tokenizer(tok)
    require(bool(weights),"safetensors weights required")
    tensor_map={}
    for fname,tensors in weights.items():
        for name in tensors:
            require(name not in tensor_map,"duplicate tensor across shards")
            tensor_map[name]=fname
    if len(weights)>1 or "model.safetensors.index.json" in metadata:
        index=metadata.get("model.safetensors.index.json")
        require(type(index) is dict and index.get("weight_map")==tensor_map,"weight index must exactly match all safetensors shards")
        size=index.get("metadata",{}).get("total_size") if isinstance(index.get("metadata",{}),dict) else None
        if size is not None:require(type(size) is int and size==sum(sum(t.values()) for t in weights.values()),"weight index byte count mismatch")
    else:require(set(weights)=={"model.safetensors"},"single unindexed weight must be model.safetensors")
    manifest={"schema":"gpu-fabric-model-manifest-v1","files":files}
    return manifest,total,len(tensor_map)

def fsync_dir(p):
    fd=os.open(p,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:os.fsync(fd)
    finally:os.close(fd)
def write_private(path,data):
    with path.open("xb") as f:f.write(data);f.flush();os.fsync(f.fileno())
def freeze_tree(root):
    for base,dirs,names in os.walk(root,topdown=False,followlinks=False):
        for n in names:
            path=Path(base)/n;os.chmod(path,0o444)
            fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
            try:os.fsync(fd)
            finally:os.close(fd)
        os.chmod(base,0o555);fsync_dir(base)
def remove_temp(path):
    if not path.exists():return
    for base,dirs,names in os.walk(path,followlinks=False):
        os.chmod(base,0o700)
    shutil.rmtree(path)

class ModelStore:
    def __init__(self,staging_root,store_root):
        self.staging=Path(staging_root);self.root=Path(store_root)
        with directory(self.staging) as s,directory(self.root) as r:
            require(not self.staging.is_relative_to(self.root) and not self.root.is_relative_to(self.staging),"staging and publication must be separate")
            require((os.fstat(s).st_dev,os.fstat(s).st_ino)!=(os.fstat(r).st_dev,os.fstat(r).st_ino),"staging and store must be distinct")
    def prepare(self,stage_id,download_root,review_path):
        """Local operator-only: validate and materialize an exact downloaded tree.
        The HTTP interface deliberately does not accept paths or review records.
        """
        stage=checked_id(stage_id);download=Path(download_root);review_path=Path(review_path)
        require(review_path.is_absolute() and SAFEFILE.fullmatch(review_path.name),"explicit absolute review JSON file required")
        require(not download.is_relative_to(self.staging) and not self.staging.is_relative_to(download) and
                not download.is_relative_to(self.root) and not self.root.is_relative_to(download),"download and catalog must be separate")
        with directory(review_path.parent) as par:review=review_schema(read_json(par,review_path.name,1024*1024))
        with directory(self.staging) as root,directory(download) as fd:
            lock=os.open(".prepare.lock",os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_NONBLOCK,0o600,dir_fd=root);tmp=None
            try:
                st=os.fstat(lock);require(stat.S_ISREG(st.st_mode) and st.st_nlink==1,"invalid preparation lock");fcntl.flock(lock,fcntl.LOCK_EX)
                require(not os.path.lexists(self.staging/stage),"stage ID already exists; choose a new ID")
                name=".prepare-"+secrets.token_hex(16);os.mkdir(name,0o700,dir_fd=root);tmp=self.staging/name
                model=tmp/"model";model.mkdir(mode=0o700)
                manifest,total,tensors=inspect_tree(fd,review,model,allow_hf_cache=True)
                write_private(tmp/"review.json",canon(review))
                # Verify copied bytes before making the complete stage visible.
                with directory(model) as prepared:copied,_,_=inspect_tree(prepared,review)
                require(copied==manifest,"staging copy verification failed")
                for base,dirs,names in os.walk(tmp,topdown=False):fsync_dir(base)
                os.rename(name,stage,src_dir_fd=root,dst_dir_fd=root);tmp=None;os.fsync(root)
                r=self._record(review,manifest,total,tensors)
                return {**r,"stage_id":stage,"prepared":True,"installed":False,"plan_sha256":sha(canon({"schema":"gpu-fabric-model-install-plan-v1","stage_id":stage,"artifact_id":r["artifact_id"]}))}
            finally:
                if tmp is not None:remove_temp(tmp)
                os.close(lock)

    def list_staged(self):
        with directory(self.staging) as root:
            stages=sorted(n for n in os.listdir(root) if ID.fullmatch(n) and stat.S_ISDIR(os.stat(n,dir_fd=root,follow_symlinks=False).st_mode))
            require(len(stages)<=256,"staging catalog exceeds 256 bundles; archive via administrator")
            return stages
    def _record(self,review,manifest,total,tensors):
        mh=sha(canon(manifest));rh=sha(canon(review));artifact=sha(canon({"manifest_sha256":mh,"review_sha256":rh}))
        r=review["runtime"];model=self.root/artifact/"model";tok=model/r["tokenizer_subpath"]
        contract={"model_manifest_sha256":mh,"kv_bytes_per_token":r["kv_bytes_per_token"],"max_context":r["max_context"],"tokenizer_subpath":r["tokenizer_subpath"]}
        return {"artifact_id":artifact,"manifest_sha256":mh,"review_sha256":rh,"review":review,"profile":r["profile"],"files":len(manifest["files"]),"bytes":total,"tensor_count":tensors,
                "inference_profile":{"model":str(model),"tokenizer_path":str(tok),"model_manifest_path":str(self.root/artifact/"manifest.json"),"model_manifest_sha256":mh,"kv_bytes_per_token":r["kv_bytes_per_token"],"max_context":r["max_context"]},"slice_contract":contract,
                "hardware_validated":False,"commercial_authorization":False}
    def _stage(self,spec,destination=None):
        require(type(spec) is dict and set(spec)=={"stage_id"},"only operator-curated stage_id accepted")
        stage=checked_id(spec["stage_id"])
        with directory(self.staging) as root,child_dir(root,stage) as package:
            require(set(os.listdir(package))=={"review.json","model"},"stage must contain only review.json and model/")
            review=review_schema(read_json(package,"review.json",1024*1024))
            with child_dir(package,"model") as model:manifest,total,tensors=inspect_tree(model,review,destination)
        record=self._record(review,manifest,total,tensors)
        record["plan_sha256"]=sha(canon({"schema":"gpu-fabric-model-install-plan-v1","stage_id":stage,"artifact_id":record["artifact_id"]}))
        record["stage_id"]=stage
        return record,manifest
    def plan(self,spec):return self._stage(spec)[0]
    def install(self,spec,expected_plan_sha256):
        checked_hash(expected_plan_sha256)
        # Copy under same-filesystem private sibling directory, then atomically
        # publish. A cooperating install cannot overwrite an existing artifact.
        with directory(self.root) as root:
            lock=os.open(".install.lock",os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_NONBLOCK,0o600,dir_fd=root)
            tmp=None
            try:
                st=os.fstat(lock);require(stat.S_ISREG(st.st_mode) and st.st_nlink==1,"invalid installation lock")
                fcntl.flock(lock,fcntl.LOCK_EX)
                tempname=".install-"+secrets.token_hex(16);os.mkdir(tempname,0o700,dir_fd=root);tmp=self.root/tempname
                model=tmp/"model";model.mkdir(mode=0o700)
                record,manifest=self._stage(spec,model)
                require(record["plan_sha256"]==expected_plan_sha256,"stage changed since reviewed plan")
                artifact=record["artifact_id"];target=self.root/artifact
                if os.path.lexists(target):
                    existing=self.verify_model(artifact)
                    return {**existing,"plan_sha256":record["plan_sha256"],"stage_id":record["stage_id"],"installed":True,"idempotent":True}
                base={k:v for k,v in record.items() if k not in ("plan_sha256","stage_id")}
                write_private(tmp/"manifest.json",canon(manifest));write_private(tmp/"review.json",canon(record["review"]));write_private(tmp/"record.json",canon(base))
                verify_manifest(model,tmp/"manifest.json",record["manifest_sha256"])
                freeze_tree(tmp)
                os.rename(tempname,artifact,src_dir_fd=root,dst_dir_fd=root);tmp=None;os.fsync(root)
                return {**record,"installed":True,"verified":True,"idempotent":False}
            finally:
                if tmp is not None:remove_temp(tmp)
                os.close(lock)
    def _installed(self,artifact,full):
        checked_hash(artifact)
        with directory(self.root) as root,child_dir(root,artifact) as package:
            require(set(os.listdir(package))=={"model","manifest.json","review.json","record.json"},"unexpected installed artifact files")
            require(not os.fstat(package).st_mode&0o222,"published artifact directory is writable")
            for n in ("manifest.json","review.json","record.json"):
                st=os.stat(n,dir_fd=package,follow_symlinks=False)
                require(stat.S_ISREG(st.st_mode) and not st.st_mode&0o222,"published artifact metadata is writable or nonregular")
            review=review_schema(read_json(package,"review.json",1024*1024))
            manifest=read_json(package,"manifest.json",JSON_MAX);record=read_json(package,"record.json",1024*1024)
            require(type(manifest) is dict and set(manifest)=={"schema","files"} and manifest.get("schema")=="gpu-fabric-model-manifest-v1" and type(manifest.get("files")) is dict and type(record) is dict,"installed manifest invalid")
            require(all(type(row) is dict and set(row)=={"sha256","bytes"} and type(row["sha256"]) is str and HEX.fullmatch(row["sha256"]) and int_range(row["bytes"],1,MAX_BYTES) for row in manifest["files"].values()),"installed manifest file entry invalid")
            expected=sha(canon({"manifest_sha256":sha(canon(manifest)),"review_sha256":sha(canon(review))}))
            require(expected==artifact and record.get("artifact_id")==artifact and record.get("manifest_sha256")==sha(canon(manifest)) and record.get("review_sha256")==sha(canon(review)),"artifact identity mismatch")
            require(type(record.get("tensor_count")) is int and record["tensor_count"]>0,"invalid artifact record")
            total=sum(row["bytes"] for row in manifest["files"].values())
            recomputed=self._record(review,manifest,total,record["tensor_count"])
            require(record==recomputed,"installed metadata does not match review")
            if full:
                with child_dir(package,"model") as model:actual,actual_bytes,tensors=inspect_tree(model,review,readonly=True)
                require(manifest==actual and total==actual_bytes and tensors==record["tensor_count"],"installed model bytes differ from manifest")
                verify_manifest(self.root/artifact/"model",self.root/artifact/"manifest.json",record["manifest_sha256"])
            return {**record,"installed":True,"verified":full}
    def list_models(self):
        with directory(self.root) as root:ids=sorted(n for n in os.listdir(root) if HEX.fullmatch(n))
        require(len(ids)<=256,"installed catalog exceeds 256 artifacts; archive via administrator")
        return [self._installed(i,False) for i in ids]
    def verify_model(self,alias):return self._installed(alias,True)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--staging-root",required=True);p.add_argument("--store-root",required=True)
    q=p.add_subparsers(dest="action",required=True)
    for n in ("plan","install"):
        sub=q.add_parser(n);sub.add_argument("--stage-id",required=True)
        if n=="install":sub.add_argument("--expected-plan-sha256",required=True)
    prepare=q.add_parser("prepare");prepare.add_argument("--stage-id",required=True);prepare.add_argument("--download-root",required=True);prepare.add_argument("--review-file",required=True)
    q.add_parser("list");q.add_parser("list-staged");v=q.add_parser("verify");v.add_argument("--artifact-id",required=True)
    a=p.parse_args()
    try:
        store=ModelStore(a.staging_root,a.store_root)
        if a.action=="prepare":result=store.prepare(a.stage_id,a.download_root,a.review_file)
        elif a.action=="plan":result=store.plan({"stage_id":a.stage_id})
        elif a.action=="install":result=store.install({"stage_id":a.stage_id},a.expected_plan_sha256)
        elif a.action=="list":result=store.list_models()
        elif a.action=="list-staged":result=store.list_staged()
        else:result=store.verify_model(a.artifact_id)
        print(json.dumps(result,indent=2,sort_keys=True));return 0
    except (OSError,ValueError,KeyError,TypeError,OverflowError,RecursionError) as e:
        print(json.dumps({"error":str(e)}));return 2
if __name__=="__main__":raise SystemExit(main())

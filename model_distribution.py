"""Reviewed, content-addressed artifact distribution over trusted POSIX mounts.

Operator CLI only: no network downloads, URLs, tenant-controlled paths or model
execution. Shared filesystem must provide working cross-client advisory locks,
atomic rename and durable fsync; remote mount behaviour is an acceptance gate.
"""
import argparse
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat
import time

from model_install import (
    ModelStore, CHUNK, HEX, JSON_MAX, MAX_BYTES, MAX_FILES, SAFEFILE, canon,
    checked_hash, child_dir, directory, fsync_dir, inspect_tree, int_range,
    read_json, regular, relative, require, sha, write_private,
)

DEFAULT_RESERVE = 64 * 1024**2
MAX_QUOTA = 64 * 1024**4
MAX_ARTIFACTS = 256
PARTIAL = ".transfer-"
COPYING = ".copying"


class ArtifactRepository:
    """Same package/manifest/review contract as ModelStore, no staging required."""
    _record = ModelStore._record
    _installed = ModelStore._installed

    def __init__(self, root):
        self.root = Path(root)
        with directory(self.root):
            pass

    def catalog(self):
        """Metadata only; use verify() before deployment, not this listing."""
        with directory(self.root) as root:
            ids = sorted(n for n in os.listdir(root) if HEX.fullmatch(n))
        require(len(ids) <= MAX_ARTIFACTS, "artifact catalog exceeds configured bound")
        return [self._installed(a, False) for a in ids]

    def verify(self, artifact_id):
        return self._installed(artifact_id, True)

    def manifest(self, artifact_id):
        record = self._installed(artifact_id, False)
        with directory(self.root) as root, child_dir(root, artifact_id) as package:
            document = read_json(package, "manifest.json", JSON_MAX)
            require(sha(canon(document)) == record["manifest_sha256"], "manifest changed after review")
            files = document["files"]
            require(1 <= len(files) <= MAX_FILES, "manifest inventory outside bound")
            for name in files:
                p = relative(name)
                require(str(p) != "." and len(p.parts) <= 32, "invalid manifest filename")
            require(sum(v["bytes"] for v in files.values()) == record["bytes"] <= MAX_BYTES, "invalid manifest capacity")
            # Validate path inventory, permissions, lengths and object types on
            # the source without reading all remote shards. Copied and reused
            # bytes are always compared against the anchored manifest below.
            with child_dir(package, "model") as model:
                observed = tree_stat(model, readonly=True)
            require(observed == {k:v["bytes"] for k,v in files.items()}, "source tree differs from reviewed manifest")
        return record, document


def tree_stat(fd, *, readonly=False, prefix=PurePosixPath("."), depth=0, limit=MAX_FILES):
    """Bounded descriptor-only recursive lstat of a model tree."""
    require(depth <= 32, "model directory nesting exceeds bound")
    if readonly:
        require(not os.fstat(fd).st_mode & 0o222, "published directory is writable")
    result = {}
    names = os.listdir(fd)
    require(len(names) <= limit, "model directory entries exceed bound")
    for name in names:
        require(SAFEFILE.fullmatch(name), "unexpected or hidden model filename")
        p = prefix / name
        st = os.stat(name, dir_fd=fd, follow_symlinks=False)
        if stat.S_ISDIR(st.st_mode):
            with child_dir(fd, name) as folder:
                nested = tree_stat(folder, readonly=readonly, prefix=p, depth=depth+1, limit=limit)
            require(nested, "unexpected empty model directory")
            result.update(nested)
        else:
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and 0 < st.st_size <= MAX_BYTES, "nonregular, hardlink or invalid size")
            if readonly:
                require(not st.st_mode & 0o222, "published file is writable")
            result[str(p)] = st.st_size
        require(len(result) <= limit and sum(result.values()) <= MAX_BYTES, "model tree exceeds bound")
    return result


@contextlib.contextmanager
def model_file(root_path, artifact, filename, *, partial=False):
    """Never follow model or file symlinks, including intermediate components."""
    parts = relative(filename).parts
    require(parts, "invalid model filename")
    with contextlib.ExitStack() as stack:
        fd = stack.enter_context(directory(root_path))
        fd = stack.enter_context(child_dir(fd, PARTIAL+artifact if partial else artifact))
        fd = stack.enter_context(child_dir(fd, "model"))
        for part in parts[:-1]:
            fd = stack.enter_context(child_dir(fd, part))
        f, st = stack.enter_context(regular(fd, parts[-1]))
        require(not st.st_mode & 0o222, "published or completed partial model file is writable")
        yield f, st


def hash_file(root, artifact, filename, expected, *, partial=False):
    with model_file(root, artifact, filename, partial=partial) as (f, st):
        require(st.st_size == expected["bytes"], "file length differs from manifest")
        h = hashlib.sha256()
        for chunk in iter(lambda:f.read(CHUNK), b""):
            h.update(chunk)
        require(h.hexdigest() == expected["sha256"], "file hash differs from manifest")


@contextlib.contextmanager
def store_lock(fd, wait_seconds=30):
    require(int_range(wait_seconds, 0, 300), "invalid lock wait time")
    # Same writer lock as ModelStore.install, so concurrent cooperative local
    # installs and distributions cannot race publication or capacity checks.
    lock = os.open(".install.lock", os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_NONBLOCK, 0o600, dir_fd=fd)
    try:
        st = os.fstat(lock)
        require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "invalid repository writer lock")
        until = time.monotonic() + wait_seconds
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
                break
            except BlockingIOError:
                require(time.monotonic() < until, "repository writer lock timed out")
                time.sleep(min(.1, max(0, until-time.monotonic())))
        yield
    finally:
        os.close(lock)


def safe_partial(root, artifact):
    """Open or create only the deterministic private sibling staging package."""
    name = PARTIAL + artifact
    try:
        os.mkdir(name, 0o700, dir_fd=root)
    except FileExistsError:
        pass
    with child_dir(root, name) as fd:
        # Interrupted after chmod/read-only and before rename is recoverable.
        os.fchmod(fd, 0o700)
        names = set(os.listdir(fd))
        require(names <= {"model", "manifest.json", "review.json", "record.json", COPYING}, "unexpected partial package entry")
        for n in names - {"model"}:
            st = os.stat(n, dir_fd=fd, follow_symlinks=False)
            require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "invalid partial metadata/file")
            # Metadata is regenerated from the anchored source. A partially
            # written transient copy is discarded, never treated as complete.
            os.unlink(n, dir_fd=fd)
        if "model" not in names:
            os.mkdir("model", 0o700, dir_fd=fd)
        os.fsync(fd)
    return name


def partial_inventory(root, name):
    """Count partial model bytes; incomplete directory may have empty folders."""
    with child_dir(root, name) as fd:
        names=set(os.listdir(fd))
        require(names <= {"model","manifest.json","review.json","record.json",COPYING}, "unexpected partial package entry")
        for n in names-{"model"}:
            st=os.stat(n,dir_fd=fd,follow_symlinks=False)
            require(stat.S_ISREG(st.st_mode) and st.st_nlink==1 and 0<=st.st_size<=MAX_BYTES,"invalid partial package entry")
        if "model" not in names:
            return {}
        with child_dir(fd, "model") as model:
            result = {}
            def walk(d, prefix, depth):
                require(depth <= 32, "partial tree nesting exceeds bound")
                entries = os.listdir(d)
                require(len(entries) <= MAX_FILES, "partial tree entries exceed bound")
                for n in entries:
                    require(SAFEFILE.fullmatch(n), "unexpected partial model filename")
                    p = prefix / n
                    s = os.stat(n, dir_fd=d, follow_symlinks=False)
                    if stat.S_ISDIR(s.st_mode):
                        with child_dir(d, n) as c:walk(c, p, depth+1)
                    else:
                        require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and 0<s.st_size<=MAX_BYTES, "invalid partial file")
                        result[str(p)] = s.st_size
                    require(len(result)<=MAX_FILES and sum(result.values())<=MAX_BYTES, "partial inventory exceeds bound")
            walk(model,PurePosixPath("."),0)
        return result


def prepare_destination_dirs(partial_root, files):
    allowed = set()
    for n in files:
        allowed.update(str(p) for p in relative(n).parents if str(p)!=".")
    with directory(partial_root/"model") as root:
        def walk(fd, prefix):
            os.fchmod(fd, 0o700)
            for n in os.listdir(fd):
                st = os.stat(n, dir_fd=fd, follow_symlinks=False)
                p = prefix/n
                if stat.S_ISDIR(st.st_mode):
                    require(str(p) in allowed, "unreviewed partial model directory")
                    with child_dir(fd,n) as c:walk(c,p)
                else:
                    require(str(p) in files and stat.S_ISREG(st.st_mode) and st.st_nlink==1, "unreviewed partial model file")
        walk(root,PurePosixPath("."))
    # Paths are all strictly validated; destination is operator-owned and held
    # under the cooperative writer lock. Never traverse tenant-controlled roots.
    for n in sorted(allowed,key=lambda x:(len(PurePosixPath(x).parts),x)):
        (partial_root/"model"/n).mkdir(mode=0o700,exist_ok=True)


def copy_file(source, source_artifact, source_name, target_dir, name, expected, reserve):
    v = os.statvfs(target_dir)
    require(v.f_bavail*v.f_frsize >= expected["bytes"]+reserve, "insufficient local/shared free space")
    pending = target_dir/COPYING
    final = target_dir/"model"/name
    h = hashlib.sha256()
    length = 0
    # Create an exclusive temporary file outside the model tree and rename it
    # only after full length+hash verification; interrupted copies are unsafe.
    with model_file(source, source_artifact, source_name) as (f,st):
        require(st.st_size == expected["bytes"], "source size differs from manifest")
        pfd = os.open(pending,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
        try:
            with os.fdopen(pfd,"wb") as out:
                for block in iter(lambda:f.read(CHUNK),b""):
                    length += len(block)
                    require(length <= expected["bytes"], "source changed while copying")
                    h.update(block);out.write(block)
                require(length == expected["bytes"] and h.hexdigest() == expected["sha256"], "source content hash differs from manifest")
                out.flush();os.fsync(out.fileno());os.fchmod(out.fileno(),0o444);os.fsync(out.fileno())
            require(not os.path.lexists(final), "partial destination already exists")
            os.rename(pending, final)
            fsync_dir(final.parent);fsync_dir(target_dir)
        finally:
            if os.path.lexists(pending):
                # No arbitrary path; only our exclusive pending object.
                pending.unlink()


def transfer(source_root,destination_root,artifact_id,*,max_bytes=MAX_BYTES,reserve_bytes=DEFAULT_RESERVE,max_files=None,lock_wait=30):
    """Distribute an immutable artifact, resuming only hash-verified full files.

    max_files is a deliberate time-slice control: after that many additional
    copies, return partial progress with no published artifact. On retry, files
    already copied and verified are retained; an interrupted shard is recopied.
    Matching local files from older reviewed artifacts avoid shared-link copies
    without hardlinking or trusting stale hashes.
    """
    artifact = checked_hash(artifact_id)
    require(int_range(max_bytes,1,MAX_QUOTA), "invalid total model capacity")
    require(int_range(reserve_bytes,0,2**40), "invalid free disk reserve")
    require(max_files is None or int_range(max_files,1,MAX_FILES), "invalid file work limit")
    src=ArtifactRepository(source_root);dst=ArtifactRepository(destination_root)
    require(not src.root.is_relative_to(dst.root) and not dst.root.is_relative_to(src.root), "source and destination must be separate")
    with directory(src.root) as sf, directory(dst.root) as df:
        require((os.fstat(sf).st_dev,os.fstat(sf).st_ino)!=(os.fstat(df).st_dev,os.fstat(df).st_ino),"source and destination must differ")
        record,manifest=src.manifest(artifact)
        files=manifest["files"];total=record["bytes"]
        with store_lock(df,lock_wait):
            if os.path.lexists(dst.root/artifact):
                result=dst.verify(artifact)
                return {"artifact_id":artifact,"manifest_sha256":record["manifest_sha256"],"complete":True,"already_cached":True,"copied_files":0,"source_bytes":0,"local_reused_bytes":total,"total_bytes":total,"record":result}
            catalog=dst.catalog()
            require(len(catalog)<MAX_ARTIFACTS,"artifact catalog full")
            existing=sum(r["bytes"] for r in catalog)
            partial_names=sorted(n for n in os.listdir(df) if n.startswith(PARTIAL))
            require(len(partial_names)<=MAX_ARTIFACTS,"partial artifact catalog exceeds bound")
            partial_other=0
            for name in partial_names:
                require(HEX.fullmatch(name[len(PARTIAL):]),"unexpected partial directory")
                if name!=PARTIAL+artifact:
                    partial_other+=sum(partial_inventory(df,name).values())
                    with child_dir(df,name) as other:
                        if COPYING in os.listdir(other):
                            partial_other+=os.stat(COPYING,dir_fd=other,follow_symlinks=False).st_size
            require(existing+partial_other+total<=max_bytes,"model repository capacity exceeded")
            name=safe_partial(df,artifact);stage=dst.root/name
            prepare_destination_dirs(stage,files)
            cached=partial_inventory(df,name)
            for n,size in cached.items():
                require(n in files and size==files[n]["bytes"],"partial content differs from manifest")
                hash_file(dst.root,artifact,n,files[n],partial=True)
            todo={k:v for k,v in files.items() if k not in cached}
            needed=sum(v["bytes"] for v in todo.values())
            v=os.statvfs(stage)
            require(v.f_bavail*v.f_frsize>=needed+reserve_bytes,"insufficient free space for remaining model files")
            local={};wanted={(e["sha256"],e["bytes"]) for e in todo.values()}
            for old in catalog:
                if not wanted-set(local):
                    break
                # Metadata and path inventory checked; every reused byte is
                # still rehashed while copying. No hardlink across versions.
                _,oldm=dst.manifest(old["artifact_id"])
                for n,e in oldm["files"].items():
                    key=(e["sha256"],e["bytes"])
                    if key in wanted:local.setdefault(key,(old["artifact_id"],n))
            new_count=0;source_bytes=0;local_bytes=0
            for n,e in sorted(todo.items()):
                if max_files is not None and new_count>=max_files:
                    break
                match=local.get((e["sha256"],e["bytes"]))
                if match:
                    copy_file(dst.root,*match,stage,n,e,reserve_bytes);local_bytes+=e["bytes"]
                else:
                    copy_file(src.root,artifact,n,stage,n,e,reserve_bytes);source_bytes+=e["bytes"]
                new_count+=1
            done=len(cached)+new_count
            progress={"artifact_id":artifact,"manifest_sha256":record["manifest_sha256"],"complete":done==len(files),"already_cached":False,
                      "copied_files":new_count,"resumed_files":len(cached),"verified_files":done,"total_files":len(files),
                      "source_bytes":source_bytes,"local_reused_bytes":local_bytes,"resumed_bytes":sum(cached.values()),"total_bytes":total}
            if not progress["complete"]:
                return progress
            # Atomically publish only after full validation using ModelStore's
            # Safetensors/tokenizer/license inspection. Rebase path-dependent
            # record to the actual destination root without changing identity.
            with directory(stage/"model") as f:
                actual,count,tensors=inspect_tree(f,record["review"])
            require(actual==manifest and count==total and tensors==record["tensor_count"],"final model verification failed")
            target_record=dst._record(record["review"],manifest,total,tensors)
            require(target_record["artifact_id"]==artifact,"rebased artifact identity mismatch")
            for filename,value in (("manifest.json",manifest),("review.json",record["review"]),("record.json",target_record)):
                write_private(stage/filename,canon(value))
            from model_install import freeze_tree
            freeze_tree(stage)
            require(not os.path.lexists(dst.root/artifact),"artifact appeared during publication")
            os.rename(name,artifact,src_dir_fd=df,dst_dir_fd=df)
            os.fsync(df)
            progress["record"]=dst.verify(artifact)
            return progress


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source-root",help="operator-owned installed local ModelStore root")
    p.add_argument("--repository-root",required=True,help="operator-owned shared filesystem root")
    p.add_argument("--cache-root",help="operator-owned node-local cache root")
    p.add_argument("--max-bytes",type=int,default=MAX_BYTES)
    p.add_argument("--reserve-bytes",type=int,default=DEFAULT_RESERVE)
    p.add_argument("--lock-wait",type=int,default=30)
    q=p.add_subparsers(dest="action",required=True)
    for n in ("publish","fetch"):
        sub=q.add_parser(n);sub.add_argument("--artifact-id",required=True);sub.add_argument("--max-files",type=int)
    cat=q.add_parser("catalog");cat.add_argument("--location",choices=("repository","cache"),default="repository")
    ver=q.add_parser("verify");ver.add_argument("--artifact-id",required=True);ver.add_argument("--location",choices=("repository","cache"),default="repository")
    a=p.parse_args(argv)
    try:
        if a.action in ("publish","fetch"):
            source=a.source_root if a.action=="publish" else a.repository_root
            target=a.repository_root if a.action=="publish" else a.cache_root
            require(source and target,"configured source/destination root required")
            out=transfer(source,target,a.artifact_id,max_bytes=a.max_bytes,reserve_bytes=a.reserve_bytes,max_files=a.max_files,lock_wait=a.lock_wait)
        else:
            root=a.repository_root if a.location=="repository" else a.cache_root
            require(root,"configured root required")
            repo=ArtifactRepository(root)
            out=repo.catalog() if a.action=="catalog" else repo.verify(a.artifact_id)
        print(json.dumps(out,indent=2,sort_keys=True));return 0
    except (OSError,ValueError,KeyError,TypeError,OverflowError,RecursionError) as exc:
        print(json.dumps({"error":str(exc)}));return 2

if __name__=="__main__":
    raise SystemExit(main())

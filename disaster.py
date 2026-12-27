"""SQLite application backup and fenced restore on trusted local POSIX paths.

Operator must isolate the old site before promotion. No measured production RPO/RTO.
Checksums detect corruption, not malicious replacement of the complete archive.
"""
import argparse,contextlib,hashlib,json,math,os,re,sqlite3,shutil,stat,time,uuid
from pathlib import Path
from storage import from_config,check,PosixStore,KEY,LIMIT
from pgstore import StorageUnavailable
from upgrade import locked
from sqlite_security import connect_checked,check_schema

FORMAT="gpu-fabric-sqlite-012"
def sha(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for block in iter(lambda:f.read(1024*1024),b""):h.update(block)
    return h.hexdigest()
def sync(path):
    fd=os.open(path,os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)
def strict_json(raw):
    def pairs(items):
        d={}
        for k,v in items:
            if k in d:raise ValueError("duplicate JSON key")
            d[k]=v
        return d
    def bad(_):raise ValueError("non-finite JSON value")
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=bad)
def regular(path):
    path=Path(path)
    if not stat.S_ISREG(path.lstat().st_mode):raise ValueError("not a regular file: "+str(path))
    return path
def archive_file(root,relative):
    p=root
    for part in Path(relative).parts:
        if part in ("..",".","/"):raise ValueError("unsafe archive path")
        p=p/part
        if p.is_symlink():raise ValueError("symlinks not permitted in archive")
    return regular(p)
def sidecars(path):
    return [Path(str(path)+suffix) for suffix in ("-wal","-shm","-journal")]
def no_sidecars(path):
    if any(os.path.lexists(p) for p in sidecars(path)):raise ValueError("unexpected database sidecar")
def opened(path):
    return connect_checked(regular(path).resolve().as_uri()+"?mode=ro","hub",uri=True)
def inspect(db,allow_guard=False):
    with contextlib.closing(opened(db)) as c:
        if c.execute("PRAGMA integrity_check").fetchall()!=[("ok",)]:raise ValueError("database integrity failure")
        if not c.execute("SELECT v FROM hub_meta WHERE k='policy_hash'").fetchone():raise ValueError("not an initialized Hub ledger")
        if not allow_guard and c.execute("SELECT v FROM hub_meta WHERE k='dr_guard'").fetchone():raise ValueError("cannot restore or back up a fenced ledger")
        refs={}
        for job,encoded in c.execute("SELECT id,result_ref FROM jobs WHERE result_ref IS NOT NULL"):
            ref=strict_json(encoded);check(ref)
            if set(ref)!={"key","sha256","bytes"} or ref["key"].split("/")[1]!=job:raise ValueError("object reference does not match job")
            if ref["key"] in refs and refs[ref["key"]]!=ref:raise ValueError("conflicting object references")
            refs[ref["key"]]=ref
        return list(refs.values())
def write_new(path,data):
    with os.fdopen(os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"wb") as f:
        f.write(data);f.flush();os.fsync(f.fileno())
def backup(source,dest,store=None):
    source=regular(source);dest=Path(dest)
    dest.mkdir(mode=0o700,parents=False,exist_ok=False)
    db=dest/"ledger.sqlite";start=time.time()
    # Manifest is the commit marker: an interrupted backup without it is invalid.
    write_new(db,b"")
    with contextlib.closing(opened(source)) as src,contextlib.closing(connect_checked(db,"hub",allow_partial=True)) as dst:
        src.backup(dst)
        check_schema(dst,"hub")
        dst.execute("PRAGMA journal_mode=DELETE")
    no_sidecars(db);sync(db);refs=inspect(db)
    if refs and not store:raise ValueError("result backend required for complete backup")
    objects={}
    for ref in refs:
        data=store.get(ref);check(ref,data);target=dest/"objects"/ref["key"];target.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        write_new(target,data);objects[ref["key"]]=ref
        for directory in (target.parent,target.parent.parent,dest/"objects"):sync(directory)
    m={"id":str(uuid.uuid4()),"format":FORMAT,"started":start,"finished":time.time(),"database_sha256":sha(db),"objects":objects,"storage_identity":store.identity if store else None}
    tmp=dest/".manifest.pending"
    write_new(tmp,json.dumps(m,indent=2).encode());sync(dest)
    os.link(tmp,dest/"manifest.json")
    tmp.unlink();sync(dest);sync(dest.parent)
    return m
def read_object(src,ref,prefix="objects/"):
    check(ref)
    p=archive_file(src,prefix+ref["key"])
    with open(p,"rb") as f:raw=f.read(ref["bytes"]+1)
    check(ref,raw);return raw
def verify(source):
    src=Path(source)
    if src.is_symlink() or not src.is_dir():raise ValueError("archive directory required")
    src=src.resolve()
    m=strict_json(archive_file(src,"manifest.json").read_text())
    if not isinstance(m,dict) or set(m)!={"id","format","started","finished","database_sha256","objects","storage_identity"}:raise ValueError("invalid backup manifest")
    if not isinstance(m["id"],str) or str(uuid.UUID(m["id"]))!=m["id"]:raise ValueError("invalid backup ID")
    if any(type(m[k]) not in (int,float) or not math.isfinite(m[k]) or m[k]<0 for k in ("started","finished")) or m["finished"]<m["started"]:raise ValueError("invalid backup times")
    if m["storage_identity"] is not None and (not isinstance(m["storage_identity"],str) or not m["storage_identity"]):raise ValueError("invalid storage identity")
    db=archive_file(src,"ledger.sqlite");no_sidecars(db)
    if m["format"]!=FORMAT or sha(db)!=m["database_sha256"]:raise ValueError("backup checksum mismatch")
    refs=inspect(db)
    if {r["key"]:r for r in refs}!=m["objects"] or (refs and not m["storage_identity"]):raise ValueError("backup object manifest mismatch")
    for ref in m["objects"].values():read_object(src,ref)
    return m
def _fence_staging(staging,m,now):
    with contextlib.closing(connect_checked(staging,"hub")) as c:
        c.execute("PRAGMA journal_mode=DELETE");c.execute("PRAGMA synchronous=FULL")
        with c:
            lost=c.execute("UPDATE jobs SET status='lost',ended=?,payload='',error='restored snapshot; execution after backup unknown; not replayed',lost_attempts=lost_attempts+1 WHERE status IN ('queued','running')",(now,)).rowcount
            c.execute("UPDATE batches SET state='expired' WHERE state='active'")
            # Fenced snapshots must reject old observed sessions, not merely
            # clear current bindings (which would allow old re-registration).
            c.execute("INSERT INTO worker_departures(worker,session,departed) SELECT id,session,? FROM peers WHERE session IS NOT NULL ON CONFLICT DO NOTHING",(now,))
            c.execute("INSERT INTO worker_departures(worker,session,departed) SELECT DISTINCT worker,session,? FROM batches WHERE worker IS NOT NULL AND session IS NOT NULL ON CONFLICT DO NOTHING",(now,))
            # Recovery must not silently clear a pre-existing device quarantine.
            c.execute("UPDATE peers SET state=CASE WHEN state='quarantined' THEN state ELSE 'offline' END,active=NULL,session=NULL")
            c.execute("DELETE FROM inventory")
            c.execute("DELETE FROM cache_inventory")
            c.execute("DELETE FROM batch_perf_context")
            c.execute("DELETE FROM job_events WHERE job IN (SELECT id FROM jobs WHERE status='lost')")
            c.execute("INSERT INTO hub_meta VALUES('dr_guard',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",("pending:"+m["id"],))
    no_sidecars(staging);sync(staging)
    with contextlib.closing(opened(staging)) as c:
        if c.execute("SELECT v FROM hub_meta WHERE k='dr_guard'").fetchone()!=("pending:"+m["id"],):raise ValueError("restore guard failed")
        if c.execute("PRAGMA integrity_check").fetchall()!=[("ok",)]:raise ValueError("restore integrity check failed")
    return lost
def restore(source,target,store=None):
    start=time.monotonic();src=Path(source);target=Path(target).absolute()
    if os.path.lexists(target):raise FileExistsError("restore requires a NEW database path")
    m=verify(src);src=src.resolve()
    if m["storage_identity"]!=(store.identity if store else None):raise ValueError("logical storage identity differs; verify intended DR mapping")
    with locked(target):
        if os.path.lexists(target):raise FileExistsError("restore requires a NEW database path")
        no_sidecars(target)
        # Copy to a private staging file on the same filesystem; never expose an unguarded ledger.
        staging=target.with_name("."+target.name+".restore-"+uuid.uuid4().hex)
        fd=os.open(staging,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
        try:
            with os.fdopen(fd,"wb") as out,open(archive_file(src,"ledger.sqlite"),"rb") as inp:
                shutil.copyfileobj(inp,out);out.flush();os.fsync(out.fileno())
            if sha(staging)!=m["database_sha256"]:raise ValueError("backup changed during restore")
            for ref in m["objects"].values():
                raw=read_object(src,ref)
                if store.put(ref["key"].split("/")[1],raw)!=ref:raise ValueError("restored object mismatch")
            now=time.time();lost=_fence_staging(staging,m,now)
            no_sidecars(target)
            os.link(staging,target) # atomic no-overwrite publication of a fully guarded ledger
            sync(target.parent)
        finally:
            # Only remove files created by this invocation. Interrupted staging files
            # are not valid active ledgers and require operator review.
            for p in [staging,*sidecars(staging)]:
                if os.path.lexists(p):p.unlink()
    return {"backup_id":m["id"],"restored_jobs_marked_unknown":lost,"restore_elapsed_s":round(time.monotonic()-start,4),"backup_age_seconds":max(0,now-m["finished"]),"promotion_required":True}
def promote(target,backup_id,source_fenced=False):
    if not source_fenced:raise ValueError("operator must isolate old primary/workers and attest fencing before promotion")
    target=regular(target)
    with locked(target),contextlib.closing(connect_checked(target,"hub")) as c:
        with c:
            c.execute("BEGIN IMMEDIATE")
            row=c.execute("SELECT v FROM hub_meta WHERE k='dr_guard'").fetchone()
            if not row or row[0]!="pending:"+backup_id:raise ValueError("restore ID mismatch")
            c.execute("DELETE FROM hub_meta WHERE k='dr_guard'")
    return {"promoted":True,"backup_id":backup_id,"warning":"operator-attested old-primary fencing, not independently verified"}
def audit(source,store,confirm_stopped=False,grace_seconds=86400):
    """Read-only inventory against one stopped SQLite ledger; NEVER delete or move objects."""
    if not confirm_stopped:raise ValueError("operator must stop all writers/backup readers and confirm dedicated store")
    if not isinstance(store,PosixStore):raise ValueError("offline audit supports POSIX only")
    if type(grace_seconds) is not int or grace_seconds<86400:raise ValueError("minimum grace is 24 hours")
    source=regular(source);cutoff=time.time()-grace_seconds
    with locked(source):
        refs={r["key"]:r for r in inspect(source,allow_guard=True)}
        report={"referenced":len(refs),"verified":0,"missing":[],"corrupt":[],"unreferenced_older_than_grace":[],"unreferenced_recent":[],"unrecognized":[],"read_only":True,"disposition":"Review against every ledger and retained backup before any operator-managed action; no automatic deletion."}
        for key,ref in refs.items():
            try:read_object(store.root,ref,prefix="");report["verified"]+=1
            except FileNotFoundError:report["missing"].append(key)
            except (StorageUnavailable,ValueError,OSError):report["corrupt"].append(key)
        base=store.root/"results"
        if base.is_symlink():report["unrecognized"].append("results")
        elif base.exists() and not base.is_dir():report["unrecognized"].append("results")
        elif base.exists():
            for jobdir in sorted(base.iterdir()):
                if jobdir.is_symlink() or not jobdir.is_dir() or not re.fullmatch(r"[0-9a-f-]{36}",jobdir.name):
                    report["unrecognized"].append(str(jobdir.relative_to(store.root)));continue
                for obj in sorted(jobdir.iterdir()):
                    key=str(obj.relative_to(store.root))
                    if obj.is_symlink() or not obj.is_file() or not KEY.fullmatch(key):
                        report["unrecognized"].append(key);continue
                    if key not in refs:
                        report["unreferenced_older_than_grace" if obj.stat().st_mtime<=cutoff else "unreferenced_recent"].append(key)
        return report
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=["backup","verify","restore","promote","audit"]);p.add_argument("--source");p.add_argument("--target");p.add_argument("--config");p.add_argument("--backup-id");p.add_argument("--confirm-source-fenced",action="store_true");p.add_argument("--confirm-all-stopped-and-dedicated-store",action="store_true");p.add_argument("--grace-seconds",type=int,default=86400);a=p.parse_args()
    config=json.loads(Path(a.config).read_text()).get("result_storage") if a.config else None
    if a.action=="audit":
        if not config or config.get("kind")!="posix" or not Path(config["root"]).is_dir():p.error("audit requires an existing POSIX result store")
        if not a.confirm_all_stopped_and_dedicated_store:p.error("audit requires stopped/dedicated-store attestation")
    store=from_config(config)
    if a.action=="backup":r=backup(a.source,a.target,store)
    elif a.action=="verify":r=verify(a.source)
    elif a.action=="restore":r=restore(a.source,a.target,store)
    elif a.action=="promote":r=promote(a.target,a.backup_id,a.confirm_source_fenced)
    else:r=audit(a.source,store,a.confirm_all_stopped_and_dedicated_store,a.grace_seconds)
    print(json.dumps(r,indent=2,ensure_ascii=False))

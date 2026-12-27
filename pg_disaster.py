"""Authenticated PostgreSQL logical backup and guarded recovery of a dedicated Hub DB.

Operator-only, trusted source, schema v1, public schema, explicit isolated target DB.
Not PITR, physical fencing, encryption, or restoration of arbitrary SQL archives.
"""
import argparse,contextlib,hashlib,hmac,json,math,os,re,shutil,stat,subprocess,tempfile,time,uuid,sqlite3
from pathlib import Path
from disaster import archive_file,read_object,sha,sync,strict_json,write_new
from sqlite_security import HUB_DDL
from pgstore import LOCK_KEY,schema
from storage import check,from_config,PosixStore,S3Store,validate_s3_origin

LEGACY_FORMAT="gpu-fabric-pg-data-v1"
FORMAT="gpu-fabric-pg-data-v2"
SEAL_KEY="dr_ledger_hmac"
DUMP="ledger.pgdump"
NAME=re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,62}\Z")
HEX=re.compile(r"[0-9a-f]{64}\Z")
DB_KEYS={"host":"PGHOST","hostaddr":"PGHOSTADDR","port":"PGPORT","user":"PGUSER","password":"PGPASSWORD",
         "passfile":"PGPASSFILE","sslmode":"PGSSLMODE","sslrootcert":"PGSSLROOTCERT","sslcert":"PGSSLCERT",
         "sslkey":"PGSSLKEY","sslcrl":"PGSSLCRL","gssencmode":"PGGSSENCMODE","channel_binding":"PGCHANNELBINDING"}
def db_params(dsn):
    from psycopg.conninfo import conninfo_to_dict
    if not isinstance(dsn,str) or not dsn:raise ValueError("explicit database DSN required")
    if any(k.startswith("PG") for k in os.environ):
        raise ValueError("use a clean operator environment; supply libpq connection settings explicitly in DSN")
    try:d=conninfo_to_dict(dsn)
    except Exception:raise ValueError("invalid database DSN") from None
    if set(d)-set(DB_KEYS)-{"dbname"} or not all(d.get(k) for k in ("host","port","user","dbname","sslmode")):
        raise ValueError("dedicated DSN requires explicit host, port, user, dbname, sslmode; no options/service")
    if not NAME.fullmatch(d["dbname"]) or not NAME.fullmatch(d["user"]) or "," in d["host"] or "," in d.get("hostaddr","") or not d["port"].isdigit() or not 1<=int(d["port"])<=65535:
        raise ValueError("single dedicated database endpoint and simple database/role names required")
    # Prevent libpq from silently picking up an unrelated password file or session configuration.
    if not d.get("password") and not d.get("passfile"):raise ValueError("explicit DSN password or passfile required")
    return d
def connect(d):
    import psycopg
    try:return psycopg.connect(**d,autocommit=True,connect_timeout=5,target_session_attrs="read-write",
                               options="-c search_path=public",client_encoding="UTF8",application_name="gpu-fabric-dr")
    except Exception:raise ValueError("cannot connect to specified PostgreSQL primary") from None
def tools(bin_dir):
    base=Path(bin_dir).resolve()
    out={}
    for command in ("pg_dump","pg_restore"):
        path=base/command
        if not path.is_file() or not os.access(path,os.X_OK):raise ValueError("operator must supply trusted PostgreSQL client binaries")
        proc=subprocess.run([str(path),"--version"],capture_output=True,text=True,timeout=10)
        ver=re.search(r"PostgreSQL\) (\d+)\.",proc.stdout)
        if proc.returncode or not ver:raise ValueError("cannot determine PostgreSQL client version")
        out[command]=(str(path),int(ver.group(1)))
    if out["pg_dump"][1]!=out["pg_restore"][1]:raise ValueError("mixed PostgreSQL client versions")
    return out
def call_tool(t,command,args,d=None,timeout=900):
    # DSN secrets travel in child environment, never command args, stdout or archive.
    env={k:v for k,v in os.environ.items() if not k.startswith("PG")}
    if d:
        env.update({DB_KEYS[k]:v for k,v in d.items() if k in DB_KEYS})
        env.update(PGCONNECT_TIMEOUT="5",PGAPPNAME="gpu-fabric-dr-tool",PGCLIENTENCODING="UTF8")
    try:r=subprocess.run([t[command][0],*args],env=env,stdin=subprocess.DEVNULL,capture_output=True,text=True,timeout=timeout)
    except Exception:raise ValueError(command+" failed or timed out; inspect isolated target before retry") from None
    if r.returncode:raise ValueError(command+" failed; no success inferred; inspect isolated target with DBA")
    return r.stdout
def key_file(path):
    p=Path(path)
    st=p.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_mode & 0o077:raise ValueError("backup HMAC key must be a private regular file (0600)")
    k=p.read_bytes()
    if not 32<=len(k)<=64:raise ValueError("backup HMAC key needs 32..64 random bytes")
    return k
def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()
def mac(key,m):
    if not isinstance(key,bytes) or not 32<=len(key)<=64:raise ValueError("strong backup HMAC key required")
    return hmac.new(key,canonical(m),hashlib.sha256).hexdigest()
def storage_fingerprint(store):
    if store is None:return None
    if isinstance(store,PosixStore):
        locator=["posix",str(store.root.resolve())]
    elif isinstance(store,S3Store):
        origin=validate_s3_origin(store.c.meta.endpoint_url)
        locator=["s3",origin,store.bucket,store.prefix]
    else:raise ValueError("unsupported DR result store")
    return hashlib.sha256(canonical(locator)).hexdigest()
def schema_reference(ddl=HUB_DDL):
    with contextlib.closing(sqlite3.connect(":memory:")) as c:
        c.executescript(ddl)
        tbl=[row[0] for row in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        types={"TEXT":"text","INTEGER":"bigint","REAL":"double precision"}
        columns={n:[(r[1],types[r[2]],bool(r[3] or r[5])) for r in c.execute("PRAGMA table_info("+n+")")] for n in tbl}
        unique={}
        for n in tbl:
            keys=[]
            for r in c.execute("PRAGMA index_list("+n+")"):
                if r[2]:
                    keys.append((r[3],tuple(x[2] for x in c.execute("PRAGMA index_info("+r[1]+")"))))
            unique[n]=sorted(("p" if kind=="pk" else "u",v) for kind,v in keys)
        return tuple(tbl),columns,unique
TABLES,COLUMNS,UNIQUE=schema_reference()
def identity(c):
    row=c.execute("SELECT current_database(),oid::bigint FROM pg_database WHERE datname=current_database()").fetchone()
    if c.info.parameter_status("server_encoding")!="UTF8" or c.info.encoding!="utf-8" or c.execute("SELECT current_schema()").fetchone()[0]!="public":
        raise ValueError("DR requires dedicated UTF8 public-schema primary")
    return {"database":row[0],"oid":row[1]}
def check_namespace(c):
    if c.execute("SELECT nspname FROM pg_namespace WHERE nspname NOT IN ('public','information_schema') AND nspname NOT LIKE 'pg_%'").fetchone():
        raise ValueError("DR database must be dedicated; unexpected user schema")
    if c.execute("SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public'").fetchone():
        raise ValueError("unexpected public function/procedure")
    if c.execute("SELECT oid FROM pg_extension WHERE extname <> 'plpgsql'").fetchone():
        raise ValueError("unexpected database extension")
def check_catalog(c,empty=False,reference=None):
    tables,columns,unique=reference if reference is not None else (TABLES,COLUMNS,UNIQUE)
    check_namespace(c)
    relations=c.execute("SELECT cl.relname,cl.relkind,cl.relrowsecurity,cl.relforcerowsecurity FROM pg_class cl JOIN pg_namespace n ON n.oid=cl.relnamespace WHERE n.nspname='public' ORDER BY cl.relname").fetchall()
    if empty:
        if relations:raise ValueError("restore requires brand-new empty target; no overwrite")
        return
    if tuple(sorted(r[0] for r in relations if r[1]=="r"))!=tables or any(r[1] not in ("r","i") or r[2] or r[3] for r in relations):
        raise ValueError("unexpected PostgreSQL relation or row security")
    if c.execute("SELECT t.oid FROM pg_trigger t JOIN pg_class cl ON cl.oid=t.tgrelid JOIN pg_namespace n ON n.oid=cl.relnamespace WHERE n.nspname='public' AND NOT t.tgisinternal").fetchone():
        raise ValueError("unexpected application trigger")
    # Data-only restore never imports DDL; confirm exact field types, order,
    # nullability and uniqueness/primary keys against the reviewed static schema.
    cols=c.execute("""SELECT table_name,column_name,data_type,is_nullable FROM information_schema.columns
                           WHERE table_schema='public' ORDER BY table_name,ordinal_position""").fetchall()
    got={n:[] for n in tables}
    for n,col,typ,null in cols:got[n].append((col,typ,null=="NO"))
    if got!=columns:raise ValueError("PostgreSQL ledger column schema differs")
    rows=c.execute("""SELECT cl.relname,co.contype,array_agg(a.attname ORDER BY u.ord),co.convalidated
        FROM pg_constraint co JOIN pg_class cl ON cl.oid=co.conrelid
        JOIN pg_namespace n ON n.oid=cl.relnamespace
        CROSS JOIN LATERAL unnest(co.conkey) WITH ORDINALITY u(attnum,ord)
        JOIN pg_attribute a ON a.attrelid=cl.oid AND a.attnum=u.attnum
        WHERE n.nspname='public' GROUP BY cl.relname,co.contype,co.oid,co.convalidated""").fetchall()
    keys={n:[] for n in tables}
    pg_major=c.info.server_version//10000
    for n,k,v,validated in rows:
        if validated is not True:raise ValueError("unvalidated PostgreSQL constraint")
        # PG18 stores NOT NULL constraints in pg_constraint; prior releases
        # express these only through column attnotnull (checked above).
        if k=="n" and pg_major==18:
            if len(v)!=1 or not any(col==v[0] and notnull for col,_,notnull in columns[n]):
                raise ValueError("unexpected PostgreSQL NOT NULL constraint")
            continue
        keys[n].append((k,tuple(v)))
    if {n:sorted(v) for n,v in keys.items()}!=unique:raise ValueError("unexpected PostgreSQL uniqueness constraints")
def meta(c):
    return dict(c.execute("SELECT k,v FROM public.hub_meta").fetchall())
def counts(c):
    return {n:c.execute("SELECT count(*) FROM public."+n).fetchone()[0] for n in TABLES}
def ledger_hmac(c,key,domain,context,exclude_meta=()):
    """Stream reviewed scalar columns in deterministic PK order.
    
    Call within one consistent snapshot or a transaction holding table-write
    locks. Bind the seal to its purpose/restore identity, not just row counts.
    """
    mac(key,{})
    digest=hmac.new(key,digestmod=hashlib.sha256)
    def feed(value):
        encoded=canonical(value)
        digest.update(len(encoded).to_bytes(8,"big"));digest.update(encoded)
    feed(["tensorkeel-pg-ledger-integrity-v1",domain,context])
    for n in TABLES:
        cols=[col for col,_,_ in COLUMNS[n]]
        types={col:typ for col,typ,_ in COLUMNS[n]}
        pk=next(v for kind,v in UNIQUE[n] if kind=="p")
        order=",".join(col+(' COLLATE "C"' if types[col]=="text" else "") for col in pk)
        feed(["table",n,cols])
        # A psycopg server-side cursor bounds client memory even for large ledgers.
        with c.cursor(name="dr_integrity_"+n) as cur:
            cur.execute("SELECT "+",".join(cols)+" FROM public."+n+" ORDER BY "+order)
            for row in cur:
                if n=="hub_meta" and row[0] in exclude_meta:continue
                feed(row)
        feed(["end",n])
    return digest.hexdigest()
def lock_ledger(c):
    # Unlike the Hub advisory lock, these physical relation locks also stop
    # ordinary SQL writers until the seal check and guard transition commit.
    c.execute("LOCK TABLE "+",".join("public."+n for n in TABLES)+" IN SHARE ROW EXCLUSIVE MODE")
def refs(c):
    found={}
    for job,encoded in c.execute("SELECT id,result_ref FROM public.jobs WHERE result_ref IS NOT NULL"):
        ref=strict_json(encoded);check(ref)
        if set(ref)!={"key","sha256","bytes"} or ref["key"].split("/")[1]!=job:raise ValueError("object reference mismatch")
        if ref["key"] in found and found[ref["key"]]!=ref:raise ValueError("conflicting result reference")
        found[ref["key"]]=ref
    return found
def toc(t,path):
    listing=call_tool(t,"pg_restore",["--list",str(path)])
    seen=[]
    for ln in listing.splitlines():
        if not ln.strip() or ln.lstrip().startswith(";"):continue
        match=re.fullmatch(r"\d+;\s+\d+\s+\d+\s+TABLE DATA public ([a-z_]+) .+",ln.strip())
        if not match:raise ValueError("backup TOC contains non-approved object")
        seen.append(match.group(1))
    if tuple(sorted(seen))!=TABLES:raise ValueError("backup TOC does not match every reviewed table")
def backup(dsn,dest,key,bin_dir,store=None):
    mac(key,{});d=db_params(dsn);t=tools(bin_dir);dest=Path(dest).absolute();start=time.time()
    locator=storage_fingerprint(store)
    dest.mkdir(mode=0o700,parents=False,exist_ok=False)
    dump=dest/DUMP
    with connect(d) as c:
        c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        src=identity(c);check_catalog(c)
        if src["database"]!=d["dbname"]:raise ValueError("source DB identity mismatch")
        server=c.info.server_version//10000
        if t["pg_dump"][1]!=server:raise ValueError("source PostgreSQL and pg_dump major versions must match")
        state=meta(c)
        if set(state)!={"schema_version","policy_hash"} or state["schema_version"]!="1" or not HEX.fullmatch(state["policy_hash"]):
            raise ValueError("source must be initialized unfenced schema-v1 Hub ledger")
        sid=c.execute("SELECT pg_export_snapshot()").fetchone()[0]
        # Exact same MVCC snapshot for pg_dump and result reference collection.
        rows=counts(c);objects=refs(c)
        content=ledger_hmac(c,key,"source-snapshot",src)
        if objects and not store:raise ValueError("result backend required for complete backup")
        write_new(dump,b"")
        args=["--no-password","--format=custom","--data-only","--no-owner","--no-privileges","--strict-names",
              "--snapshot="+sid,"--file="+str(dump),"--dbname="+d["dbname"]]
        for n in TABLES:args+=["--table=public."+n]
        call_tool(t,"pg_dump",args,d)
        c.execute("COMMIT")
    sync(dump);toc(t,dump)
    for ref in objects.values():
        raw=store.get(ref);check(ref,raw)
        target=dest/"objects"/ref["key"];target.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        write_new(target,raw)
        for directory in (target.parent,target.parent.parent,dest/"objects"):sync(directory)
    m={"id":str(uuid.uuid4()),"format":FORMAT,"started":start,"finished":time.time(),"source":src,"pg_major":server,
       "policy_hash":state["policy_hash"],"dump_sha256":sha(dump),"dump_bytes":dump.stat().st_size,
       "table_counts":rows,"table_content_hmac":content,"objects":objects,"storage_identity":store.identity if store else None,"source_store_sha256":locator}
    tmp=dest/".manifest.pending";write_new(tmp,canonical({"manifest":m,"hmac_sha256":mac(key,m)}))
    sync(dest);os.link(tmp,dest/"manifest.json");tmp.unlink();sync(dest);sync(dest.parent)
    return m
def verify(source,key,bin_dir):
    src=Path(source)
    if src.is_symlink() or not src.is_dir():raise ValueError("trusted private archive directory required")
    src=src.resolve();env=strict_json(archive_file(src,"manifest.json").read_text())
    if not isinstance(env,dict) or set(env)!={"manifest","hmac_sha256"} or not isinstance(env["manifest"],dict) or not isinstance(env["hmac_sha256"],str):
        raise ValueError("invalid signed manifest")
    m=env["manifest"]
    if not hmac.compare_digest(mac(key,m),env["hmac_sha256"]):raise ValueError("backup manifest authentication failed")
    fields={"id","format","started","finished","source","pg_major","policy_hash","dump_sha256","dump_bytes","table_counts","objects","storage_identity","source_store_sha256"}
    if m.get("format")==FORMAT:
        fields.add("table_content_hmac")
        if not isinstance(m.get("table_content_hmac"),str) or not HEX.fullmatch(m["table_content_hmac"]):raise ValueError("invalid ledger content authentication")
    elif m.get("format")!=LEGACY_FORMAT:
        raise ValueError("invalid backup format")
    if set(m)!=fields:raise ValueError("invalid backup format")
    if not isinstance(m["id"],str) or str(uuid.UUID(m["id"]))!=m["id"] or type(m["pg_major"]) is not int or m["pg_major"]<14:raise ValueError("invalid backup ID or version")
    if any(type(m[k]) not in (int,float) or not math.isfinite(m[k]) or m[k]<0 for k in ("started","finished")) or m["finished"]<m["started"]:raise ValueError("invalid backup times")
    srcid=m["source"]
    if not isinstance(srcid,dict) or set(srcid)!={"database","oid"} or not isinstance(srcid["database"],str) or not NAME.fullmatch(srcid["database"]) or type(srcid["oid"]) is not int or srcid["oid"]<=0:raise ValueError("invalid source DB identity")
    if not all(isinstance(m[k],str) and HEX.fullmatch(m[k]) for k in ("policy_hash","dump_sha256")) or type(m["dump_bytes"]) is not int or m["dump_bytes"]<1:raise ValueError("invalid dump identity")
    if not isinstance(m["table_counts"],dict) or tuple(sorted(m["table_counts"]))!=TABLES or any(type(v) is not int or v<0 for v in m["table_counts"].values()) or m["table_counts"]["hub_meta"]!=2:raise ValueError("invalid table counts")
    if m["storage_identity"] is not None and (not isinstance(m["storage_identity"],str) or not m["storage_identity"]):raise ValueError("invalid storage identity")
    loc=m["source_store_sha256"]
    if (m["storage_identity"] is None)!=(loc is None) or (loc is not None and (not isinstance(loc,str) or not HEX.fullmatch(loc))):
        raise ValueError("invalid source storage locator fingerprint")
    if not isinstance(m["objects"],dict) or (m["objects"] and not m["storage_identity"]):raise ValueError("invalid result manifest")
    dump=archive_file(src,DUMP)
    if dump.stat().st_size!=m["dump_bytes"] or sha(dump)!=m["dump_sha256"]:raise ValueError("dump checksum mismatch")
    t=tools(bin_dir)
    if t["pg_restore"][1]!=m["pg_major"]:raise ValueError("logical restore requires matching major-version client")
    toc(t,dump)
    for k,ref in m["objects"].items():
        if not isinstance(ref,dict) or set(ref)!={"key","bytes","sha256"} or ref["key"]!=k:raise ValueError("invalid object manifest entry")
        read_object(src,ref)
    return m
def target_version(m,target_major=None):
    src=m["pg_major"]
    if target_major is None:return src
    if type(target_major) is not int or (src,target_major)!=(17,18):
        raise ValueError("only explicit PostgreSQL 17 to 18 logical migration supported")
    return target_major
def assert_target(c,d,m,target_major=None):
    ident=identity(c)
    if ident["database"]!=d["dbname"] or ident["database"]==m["source"]["database"]:raise ValueError("target must use a distinct database name from source")
    if c.info.server_version//10000!=target_version(m,target_major):raise ValueError("target server major does not match explicitly reviewed migration")
    return ident
def lock(c):
    c.execute("SET LOCAL lock_timeout='5s'")
    c.execute("SELECT pg_advisory_xact_lock(%s)",(LOCK_KEY,))
def restore(source,dsn,key,bin_dir,store=None,*,target_major=None):
    start=time.monotonic();src=Path(source).resolve();m=verify(source,key,bin_dir)
    d=db_params(dsn);t=tools(bin_dir);major=target_version(m,target_major)
    if m["storage_identity"]!=(store.identity if store else None):raise ValueError("logical storage identity differs; verify intended DR mapping")
    if d["dbname"]==m["source"]["database"]:raise ValueError("target database name must differ from source")
    target_store=storage_fingerprint(store)
    if target_store is not None and target_store==m["source_store_sha256"]:
        raise ValueError("recovery storage must use a distinct configured root or endpoint/bucket/prefix")
    restore_id=str(uuid.uuid4())
    # Copy authenticated dump to private staging: never execute from an
    # externally mutable archive path after verification.
    with tempfile.TemporaryDirectory(prefix="gf-pg-dr-") as td:
        dump=Path(td)/DUMP
        write_new(dump,b"")
        with open(archive_file(src,DUMP),"rb") as f,open(dump,"wb") as o:shutil.copyfileobj(f,o)
        if dump.stat().st_size!=m["dump_bytes"] or sha(dump)!=m["dump_sha256"]:raise ValueError("archive changed during restore")
        toc(t,dump)
        with connect(d) as c:
            c.execute("BEGIN")
            ident=assert_target(c,d,m,target_major);lock(c);check_catalog(c,empty=True)
            for stmt in schema(HUB_DDL).split(";"):
                if stmt.strip():c.execute(stmt)
            # A durable guard exists BEFORE any restored data becomes visible.
            c.execute("INSERT INTO public.hub_meta VALUES('dr_guard',%s)",("restoring:"+m["id"],))
            c.execute("COMMIT")
        # Failure after this point leaves the new target blocked. Never delete
        # or unguard a target on failure and never run --clean/--create.
        for ref in m["objects"].values():
            raw=read_object(src,ref)
            if store.put(ref["key"].split("/")[1],raw)!=ref:raise ValueError("restored object mismatch")
        call_tool(t,"pg_restore",["--no-password","--data-only","--no-owner","--no-privileges",
             "--single-transaction","--exit-on-error","--dbname="+d["dbname"],str(dump)],d)
        with connect(d) as c:
            c.execute("BEGIN");assert_target(c,d,m,target_major);lock(c);check_catalog(c);lock_ledger(c);check_catalog(c)
            expected=dict(m["table_counts"]);expected["hub_meta"]+=1
            if meta(c)!={"schema_version":"1","policy_hash":m["policy_hash"],"dr_guard":"restoring:"+m["id"]} or counts(c)!=expected or refs(c)!=m["objects"]:
                raise ValueError("restored ledger does not match authenticated manifest")
            if m["format"]==FORMAT and not hmac.compare_digest(ledger_hmac(c,key,"source-snapshot",m["source"],("dr_guard",)),m["table_content_hmac"]):
                raise ValueError("restored ledger row content does not match authenticated snapshot")
            for ref in m["objects"].values():check(ref,store.get(ref))
            now=float(c.execute("SELECT extract(epoch from clock_timestamp())").fetchone()[0])
            lost=c.execute("""UPDATE public.jobs SET status='lost',ended=%s,payload='',error='restored snapshot; execution after backup unknown; not replayed',lost_attempts=lost_attempts+1
                               WHERE status IN ('queued','running')""",(now,)).rowcount
            c.execute("UPDATE public.batches SET state='expired' WHERE state='active'")
            # Revoke observed old sessions, including completed historical batches;
            # old credentials/network still require external source fencing.
            c.execute("""INSERT INTO public.worker_departures(worker,session,departed)
               SELECT id,session,%s FROM public.peers WHERE session IS NOT NULL ON CONFLICT DO NOTHING""",(now,))
            c.execute("""INSERT INTO public.worker_departures(worker,session,departed)
               SELECT DISTINCT worker,session,%s FROM public.batches WHERE worker IS NOT NULL AND session IS NOT NULL ON CONFLICT DO NOTHING""",(now,))
            c.execute("UPDATE public.peers SET state=CASE WHEN state='quarantined' THEN state ELSE 'offline' END,active=NULL,session=NULL")
            for n in ("inventory","cache_inventory","batch_perf_context"):c.execute("DELETE FROM public."+n)
            c.execute("DELETE FROM public.job_events WHERE job IN (SELECT id FROM public.jobs WHERE status='lost')")
            c.execute("UPDATE public.hub_meta SET v=%s WHERE k='dr_guard'",("pending:"+m["id"],))
            c.execute("INSERT INTO public.hub_meta VALUES('dr_restore_id',%s),('dr_target_storage',%s),('dr_manifest_digest',%s)",
                      (restore_id,target_store or "none",hashlib.sha256(canonical(m)).hexdigest()))
            if target_major is not None:c.execute("INSERT INTO public.hub_meta VALUES('dr_target_major',%s)",(str(major),))
            seal=ledger_hmac(c,key,"pending-promotion",ident,(SEAL_KEY,))
            c.execute("INSERT INTO public.hub_meta VALUES(%s,%s)",(SEAL_KEY,seal))
            c.execute("COMMIT")
    return {"backup_id":m["id"],"restore_id":restore_id,"target":ident,"restored_jobs_marked_unknown":lost,
            "source_pg_major":m["pg_major"],"target_pg_major":major,"restore_elapsed_s":round(time.monotonic()-start,4),"backup_age_seconds":max(0,now-m["finished"]),"promotion_required":True,"source_row_integrity_verified":m["format"]==FORMAT}
def promote(source,dsn,key,bin_dir,evidence,store=None,*,target_major=None):
    m=verify(source,key,bin_dir);d=db_params(dsn);major=target_version(m,target_major)
    flags=("api_stopped","workers_stopped","db_write_fenced","credentials_rotated")
    fields={"backup_id","restore_id","source_database","target_database","operator","reference","isolated_at",*flags}
    if not isinstance(evidence,dict) or set(evidence)!=fields or any(evidence[f] is not True for f in flags):
        raise ValueError("explicit complete external fencing evidence required")
    if evidence["backup_id"]!=m["id"] or evidence["source_database"]!=m["source"]["database"] or evidence["target_database"]!=d["dbname"] or not isinstance(evidence["restore_id"],str) or str(uuid.UUID(evidence["restore_id"]))!=evidence["restore_id"]:
        raise ValueError("fencing evidence does not match source, target and backup")
    if any(not isinstance(evidence[f],str) or not 1<=len(evidence[f].strip())<=512 for f in ("operator","reference")):
        raise ValueError("operator and fencing evidence reference required")
    if type(evidence["isolated_at"]) not in (float,int) or not math.isfinite(evidence["isolated_at"]) or not m["started"]<=evidence["isolated_at"]<=time.time()+60:
        raise ValueError("fencing evidence timestamp invalid")
    if m["storage_identity"]!=(store.identity if store else None):raise ValueError("target storage identity differs")
    target_store=storage_fingerprint(store)
    if target_store is not None and target_store==m["source_store_sha256"]:raise ValueError("cannot promote against source storage location")
    with connect(d) as c:
        c.execute("BEGIN");ident=assert_target(c,d,m,target_major);lock(c);check_catalog(c);lock_ledger(c);check_catalog(c)
        expected={"schema_version":"1","policy_hash":m["policy_hash"],"dr_guard":"pending:"+m["id"],
                  "dr_restore_id":evidence["restore_id"],"dr_target_storage":target_store or "none",
                  "dr_manifest_digest":hashlib.sha256(canonical(m)).hexdigest()}
        if target_major is not None:expected["dr_target_major"]=str(major)
        actual=meta(c);seal=actual.pop(SEAL_KEY,None)
        if actual!=expected or refs(c)!=m["objects"]:
            raise ValueError("target is not the expected fully restored pending ledger")
        if not isinstance(seal,str) or not HEX.fullmatch(seal) or not hmac.compare_digest(seal,ledger_hmac(c,key,"pending-promotion",ident,(SEAL_KEY,))):
            raise ValueError("pending ledger integrity seal missing or invalid; restore into a new isolated target")
        for ref in m["objects"].values():check(ref,store.get(ref))
        if c.execute("SELECT 1 FROM public.jobs WHERE status IN ('queued','running') LIMIT 1").fetchone() or c.execute("SELECT 1 FROM public.batches WHERE state='active' LIMIT 1").fetchone() or c.execute("SELECT 1 FROM public.peers WHERE session IS NOT NULL OR active IS NOT NULL LIMIT 1").fetchone():
            raise ValueError("target has unsafe active state")
        now=float(c.execute("SELECT extract(epoch from clock_timestamp())").fetchone()[0])
        refhash=hashlib.sha256(canonical(evidence)).hexdigest()
        c.execute("INSERT INTO public.ops_events VALUES(%s,%s,%s,%s,%s,%s)",(str(uuid.uuid4()),now,ident["database"],"dr_promoted","operator-attested fencing evidence SHA256 "+refhash,evidence["operator"]))
        c.execute("DELETE FROM public.hub_meta WHERE k IN ('dr_guard','dr_restore_id','dr_target_storage','dr_manifest_digest','dr_target_major','dr_ledger_hmac')")
        c.execute("COMMIT")
    return {"promoted":True,"backup_id":m["id"],"restore_id":evidence["restore_id"],"target":ident,"target_pg_major":major,"fencing_evidence_sha256":refhash,
            "warning":"operator-attested fencing, not independently verified by this tool; no source writes after snapshot guaranteed"}
def abort(source,dsn,key,bin_dir,*,target_major=None,confirm_target_stopped=False):
    """Permanently guard an isolated target before promotion; never touches source."""
    if confirm_target_stopped is not True:raise ValueError("explicit target isolation and shutdown attestation required")
    m=verify(source,key,bin_dir);d=db_params(dsn);major=target_version(m,target_major)
    with connect(d) as c:
        c.execute("BEGIN");ident=assert_target(c,d,m,target_major);lock(c);check_catalog(c)
        state=meta(c);guard=state.get("dr_guard")
        if guard not in ("restoring:"+m["id"],"pending:"+m["id"]):
            raise ValueError("target is not pending for this backup; cannot abort an activated target")
        if guard.startswith("pending:") and (state.get("dr_manifest_digest")!=hashlib.sha256(canonical(m)).hexdigest() or state.get("dr_target_major")!=(str(major) if target_major is not None else None)):
            raise ValueError("pending migration evidence mismatch")
        c.execute("UPDATE public.hub_meta SET v=%s WHERE k='dr_guard'",("aborted:"+m["id"],))
        c.execute("COMMIT")
    return {"aborted":True,"target":ident,"backup_id":m["id"],"target_pg_major":major,
            "target_permanently_guarded":True,"source_changed":False,
            "warning":"source resume requires independent operator verification; no automated credential/network reversal"}
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["backup","verify","restore","promote","abort"])
    p.add_argument("--archive",required=True);p.add_argument("--key-file",required=True);p.add_argument("--pg-bin-dir",required=True)
    p.add_argument("--target-major",type=int,choices=(18,));p.add_argument("--confirm-target-stopped",action="store_true");p.add_argument("--dsn-env",default="GPU_FABRIC_DR_DSN");p.add_argument("--config");p.add_argument("--fencing-evidence")
    a=p.parse_args()
    try:
        key=key_file(a.key_file);store=from_config(strict_json(Path(a.config).read_text()).get("result_storage")) if a.config else None
        dsn=os.environ.get(a.dsn_env)
        if a.target_major is not None and a.action in ("backup","verify"):raise ValueError("target-major only for restore/promote/abort")
        if a.action=="backup":r=backup(dsn,a.archive,key,a.pg_bin_dir,store)
        elif a.action=="verify":r=verify(a.archive,key,a.pg_bin_dir)
        elif a.action=="restore":r=restore(a.archive,dsn,key,a.pg_bin_dir,store,target_major=a.target_major)
        elif a.action=="abort":r=abort(a.archive,dsn,key,a.pg_bin_dir,target_major=a.target_major,confirm_target_stopped=a.confirm_target_stopped)
        else:
            if not a.fencing_evidence:raise ValueError("explicit fencing evidence file required")
            evidence=strict_json(Path(a.fencing_evidence).read_text());r=promote(a.archive,dsn,key,a.pg_bin_dir,evidence,store,target_major=a.target_major)
        print(json.dumps(r,indent=2,ensure_ascii=False))
    except Exception as exc:
        # Avoid raw libpq/provider errors and DSNs in operator logs.
        print("DR operation failed ("+type(exc).__name__+"): "+(str(exc) if type(exc) is ValueError else "review trusted local logs and isolated target; no success inferred"),file=__import__("sys").stderr)
        raise SystemExit(1) from None
if __name__=="__main__":main()

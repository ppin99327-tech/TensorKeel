"""Offline, same-policy serving-ledger migration; only reviewed schema, no live DDL."""
import argparse,hashlib,hmac,json,math,os,time,uuid
from pathlib import Path
import pg_disaster as dr
from pgstore import schema
from serving_plane import DDL,canonical
REF=dr.schema_reference(DDL);TABLES,COLUMNS,KEYS=REF
FORMAT="tk-serving-ledger-data-v1";GUARD="migration_guard";CAP=64*1024*1024;ROW_CAP=100000
SCHEMA_HASH=hashlib.sha256(DDL.encode()).hexdigest()

def digest_config(config):
    if not isinstance(config,dict):raise ValueError("reviewed serving config required")
    replicas=(config.get("router") or {}).get("replicas");managed=config.get("managed_replicas")
    if not isinstance(replicas,dict) or not replicas or not isinstance(managed,dict) or set(replicas)!=set(managed):
        raise ValueError("all serving replicas must have reviewed managed admission gates")
    return hashlib.sha256(canonical(config).encode()).hexdigest()
def meta(c):return dict(c.execute("SELECT k,v FROM public.gf_serving_meta").fetchall())
def guard(c,value):c.execute("INSERT INTO public.gf_serving_meta VALUES(%s,%s) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(GUARD,value))
def catalog(c,empty=False):dr.check_catalog(c,empty=empty,reference=REF)
def begin(c):c.execute("BEGIN");dr.lock(c)
def identity(c):return {**dr.identity(c),"pg_major":c.info.server_version//10000}
def ensure_version(src,dst):
    if type(src) is not int or type(dst) is not int or (src,dst) not in ((17,17),(17,18),(18,18)):
        raise ValueError("only same-major 17/18 and reviewed 17-to-18 logical migration")
def check_drained(c,config):
    if c.execute("SELECT 1 FROM public.gf_serving_receipts WHERE state IN ('pending','running','uncertain') LIMIT 1").fetchone():raise ValueError("drain and reconcile all serving receipts; no ambiguous replay")
    if c.execute("SELECT 1 FROM public.gf_serving_apply_intent LIMIT 1").fetchone():raise ValueError("reconcile all reviewed replica apply intents")
    expected=config["managed_replicas"]
    actual={r[0]:(r[1],r[2],r[3]) for r in c.execute("SELECT replica,identity_sha256,controller_id,state FROM public.gf_serving_replica_gate")}
    if actual!={r:(v["identity_sha256"],v["controller_id"],"inactive") for r,v in expected.items()}:
        raise ValueError("every reviewed managed gate must be inactive and identity-matched")

def snapshot(c):
    rows={};count=0;estimated_bytes=0
    for table in TABLES:
        cols=[v[0] for v in COLUMNS[table]]
        pk=next(v for k,v in KEYS[table] if k=="p")
        selection="SELECT "+",".join(cols)+" FROM public."+table+" ORDER BY "+",".join(pk)
        found=[]
        # Server-side cursor bounds client buffering while scanning a large
        # trusted ledger; stop on byte/row budget before accumulating whole table.
        with c.cursor(name="tk_migration_"+table) as cursor:
            cursor.itersize=64
            cursor.execute(selection)
            for row in cursor:
                if table=="gf_serving_meta" and row[0]==GUARD:continue
                count+=1
                if count>ROW_CAP:raise ValueError("serving archive row capacity exceeded")
                row=list(row);estimated_bytes+=len(dr.canonical(row))+1
                if estimated_bytes>CAP:raise ValueError("serving archive byte capacity exceeded")
                found.append(row)
        rows[table]=found
    return rows

def validate_rows(rows):
    if type(rows) is not dict or set(rows)!=set(TABLES):raise ValueError("invalid exact serving table set")
    count=0
    for table,values in rows.items():
        if type(values) is not list:raise ValueError("invalid table rows")
        for row in values:
            count+=1
            if count>ROW_CAP or type(row) is not list or len(row)!=len(COLUMNS[table]):raise ValueError("invalid or oversized row set")
            for val,(_,typ,required) in zip(row,COLUMNS[table]):
                if val is None and not required:continue
                if typ=="text":valid=type(val) is str and "\x00" not in val and len(val.encode())<=2*1024*1024
                elif typ=="bigint":valid=type(val) is int and -(2**63)<=val<2**63
                else:valid=type(val) in (int,float) and math.isfinite(val)
                if not valid:raise ValueError("invalid typed archive cell")
    if len(rows["gf_serving_meta"])!=1 or rows["gf_serving_meta"][0][0]!="policy":raise ValueError("unexpected serving meta state")
    return count

def archive(path,key,config):
    p=Path(path);st=p.lstat()
    if p.is_symlink() or not p.is_file() or st.st_mode&0o077 or st.st_size>CAP:raise ValueError("private bounded archive required")
    with p.open("rb") as f:raw=f.read(CAP+1)
    if len(raw)>CAP:raise ValueError("archive too large")
    v=dr.strict_json(raw.decode())
    if not isinstance(v,dict) or set(v)!={"manifest","hmac_sha256"} or not isinstance(v["manifest"],dict):raise ValueError("invalid signed archive")
    m=v["manifest"];sig=v["hmac_sha256"]
    if not isinstance(sig,str) or not hmac.compare_digest(dr.mac(key,m),sig):raise ValueError("archive authentication failed")
    if set(m)!={"format","schema_sha256","backup_id","source","policy_sha256","rows"} or m["format"]!=FORMAT or m["schema_sha256"]!=SCHEMA_HASH or m["policy_sha256"]!=digest_config(config):
        raise ValueError("unknown schema or changed policy; separate reviewed migration required")
    if str(uuid.UUID(m["backup_id"]))!=m["backup_id"]:raise ValueError("invalid migration id")
    src=m["source"]
    if not isinstance(src,dict) or set(src)!={"database","oid","pg_major"} or not dr.NAME.fullmatch(src["database"]) or type(src["oid"]) is not int or src["oid"]<=0:raise ValueError("invalid source identity")
    ensure_version(src["pg_major"],src["pg_major"]);validate_rows(m["rows"])
    if m["rows"]["gf_serving_meta"]!=[["policy",m["policy_sha256"]]]:raise ValueError("archive policy mismatch")
    return m

def stage(source,path,key,config,confirm=False):
    if confirm is not True:raise ValueError("explicit stopped ingress/controller/engine confirmation required")
    expected=digest_config(config);dr.mac(key,{})
    p=Path(path).absolute()
    if p.exists() or p.is_symlink():raise ValueError("new private archive path required")
    with dr.connect(dr.db_params(source)) as c:
        begin(c);ident=identity(c);ensure_version(ident["pg_major"],ident["pg_major"]);catalog(c)
        if meta(c)!={"policy":expected}:raise ValueError("source policy or guard mismatch")
        check_drained(c,config);rows=snapshot(c);n=validate_rows(rows);uid=str(uuid.uuid4())
        m={"format":FORMAT,"schema_sha256":SCHEMA_HASH,"backup_id":uid,"source":ident,"policy_sha256":expected,"rows":rows}
        raw=dr.canonical({"manifest":m,"hmac_sha256":dr.mac(key,m)})
        if len(raw)>CAP:raise ValueError("serving archive exceeds size cap")
        dr.write_new(p,raw);dr.sync(p);dr.sync(p.parent)
        guard(c,"source:"+uid);c.execute("COMMIT")
    return {"backup_id":uid,"source_guarded":True,"rows":n,"archive_bytes":len(raw),"warning":"old binaries without guard must be externally fenced"}

def source_check(c,m,config):
    begin(c)
    if identity(c)!=m["source"]:raise ValueError("source identity mismatch")
    catalog(c)
    if meta(c)!={"policy":m["policy_sha256"],GUARD:"source:"+m["backup_id"]}:raise ValueError("source guard not confirmed")
    check_drained(c,config)
    if snapshot(c)!=m["rows"]:raise ValueError("source changed after signed snapshot; do not promote")

def target_check(c,m):
    ident=identity(c);ensure_version(m["source"]["pg_major"],ident["pg_major"])
    if ident["database"]==m["source"]["database"]:raise ValueError("target database must use distinct name")
    return ident

def expected_target(m):
    # Locality hints refer to actual engine cache state that does not migrate.
    return {**m["rows"],"gf_serving_locality_hint":[]}

def restore(source,target,path,key,config,confirm=False):
    if confirm is not True:raise ValueError("explicit isolated target confirmation required")
    m=archive(path,key,config);uid=m["backup_id"]
    with dr.connect(dr.db_params(source)) as s:
        source_check(s,m,config)
        with dr.connect(dr.db_params(target)) as d:
            begin(d);ident=target_check(d,m);catalog(d,empty=True)
            for stmt in schema(DDL).split(";"):
                if stmt.strip():d.execute(stmt)
            guard(d,"restoring:"+uid);d.execute("COMMIT")
        # Separate durable guard survives any subsequent failed restore.
        with dr.connect(dr.db_params(target)) as d:
            begin(d);target_check(d,m);catalog(d)
            if meta(d)!={GUARD:"restoring:"+uid}:raise ValueError("target restore guard mismatch")
            wanted=expected_target(m)
            for table in TABLES:
                cols=[v[0] for v in COLUMNS[table]];placeholders=",".join(["%s"]*len(cols))
                for row in wanted[table]:d.execute("INSERT INTO public."+table+" ("+",".join(cols)+") VALUES ("+placeholders+")",row)
            if snapshot(d)!=wanted:raise ValueError("restored serving data differs from signed snapshot")
            check_drained(d,config);guard(d,"pending:"+uid);d.execute("COMMIT")
        s.execute("ROLLBACK")
    return {"backup_id":uid,"target":ident,"target_guarded":True,"cache_hints_discarded":len(m["rows"]["gf_serving_locality_hint"])}

def promote(source,target,path,key,config,confirm=False):
    if confirm is not True:raise ValueError("explicit source external fencing, target/engine/controller inspection required")
    m=archive(path,key,config);uid=m["backup_id"]
    with dr.connect(dr.db_params(source)) as s:
        source_check(s,m,config)
        with dr.connect(dr.db_params(target)) as d:
            begin(d);ident=target_check(d,m);catalog(d)
            if meta(d)!={"policy":m["policy_sha256"],GUARD:"pending:"+uid} or snapshot(d)!=expected_target(m):raise ValueError("target not the exact pending migration")
            check_drained(d,config)
            # Irreversibly bind the source cutover to this one target BEFORE
            # unguarding it. A crash/ambiguous commit holds both; never allow
            # another pending target to promote from the same archive.
            target_hash=hashlib.sha256(dr.canonical(ident)).hexdigest()
            guard(s,"cutover:"+uid+":"+target_hash);s.execute("COMMIT")
            d.execute("DELETE FROM public.gf_serving_meta WHERE k=%s",(GUARD,));d.execute("COMMIT")
    return {"backup_id":uid,"target":ident,"promoted":True,"source_remains_guarded":True,"all_managed_gates_inactive":True}

def abort(source,target,path,key,config,confirm=False):
    if confirm is not True:raise ValueError("explicit target shutdown/isolation and source review required")
    m=archive(path,key,config);uid=m["backup_id"]
    with dr.connect(dr.db_params(source)) as s:
        source_check(s,m,config)
        with dr.connect(dr.db_params(target)) as d:
            begin(d);target_check(d,m);catalog(d)
            if meta(d).get(GUARD) not in ("restoring:"+uid,"pending:"+uid,"aborted:"+uid):raise ValueError("cannot abort an active/unknown target")
            guard(d,"aborted:"+uid);d.execute("COMMIT")
        # Target guard is confirmed first. Failure here leaves the old source
        # blocked, not two active ledgers; operator may reconcile explicitly.
        s.execute("DELETE FROM public.gf_serving_meta WHERE k=%s",(GUARD,));s.execute("COMMIT")
    return {"backup_id":uid,"aborted":True,"target_permanently_guarded":True,"source_guard_released":True,"no_restart_or_credential_changes":True}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=("stage","verify","restore","promote","abort"));p.add_argument("--archive",required=True);p.add_argument("--key-file",required=True);p.add_argument("--config",required=True);p.add_argument("--confirm-offline",action="store_true")
    a=p.parse_args();key=dr.key_file(a.key_file);config=dr.strict_json(Path(a.config).read_text())
    try:
        if a.action=="verify":
            m=archive(a.archive,key,config);r={"verified":True,"backup_id":m["backup_id"],"schema_sha256":SCHEMA_HASH,"rows":validate_rows(m["rows"])}
        else:
            src=os.environ.get("TK_SERVING_SOURCE_DSN");dst=os.environ.get("TK_SERVING_TARGET_DSN")
            r=stage(src,a.archive,key,config,a.confirm_offline) if a.action=="stage" else globals()[a.action](src,dst,a.archive,key,config,a.confirm_offline)
        print(json.dumps(r,indent=2))
    except Exception as e:
        print("Serving migration refused/failed ("+type(e).__name__+"); no success inferred; inspect isolated guard state",file=__import__("sys").stderr);raise SystemExit(1) from None
if __name__=="__main__":main()

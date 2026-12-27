"""Defense in depth for trusted local SQLite ledgers, not a CVE patch.

Never ingest arbitrary remote databases. Compare the catalog against static application
DDL before integrity checks, queries, backup or migration. Restrict virtual table and
extension operations on runtime connections. SQLite still has to parse database pages.
"""
import functools
import os

SQLITE_ENABLED=os.environ.get("GPU_FABRIC_PG_ONLY")!="1"
if SQLITE_ENABLED:
    import sqlite3
else:
    sqlite3=None
SQLITE_OPERATIONAL_ERRORS=(sqlite3.OperationalError,) if SQLITE_ENABLED else ()
def require_sqlite():
    if not SQLITE_ENABLED:
        raise RuntimeError("PostgreSQL-only runtime: SQLite is unavailable")

HUB_DDL="""
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, tenant TEXT, profile TEXT, idem TEXT, digest TEXT, payload TEXT, shape TEXT, bytes INTEGER, units INTEGER, vfinish REAL, status TEXT, created REAL, queue_deadline REAL, day INTEGER, worker TEXT, lease TEXT, started REAL, ended REAL, result TEXT, error TEXT, seconds REAL DEFAULT 0, cost REAL DEFAULT 0, attempts INTEGER DEFAULT 0, lost_attempts INTEGER DEFAULT 0, result_expires REAL, completion_deadline REAL, cost_known INTEGER DEFAULT 0, organization TEXT, result_ref TEXT, UNIQUE(tenant,idem));
CREATE TABLE IF NOT EXISTS peers(id TEXT PRIMARY KEY, physical_id TEXT UNIQUE, session TEXT, seen REAL, state TEXT, active TEXT);
CREATE TABLE IF NOT EXISTS worker_departures(worker TEXT, session TEXT, departed REAL, PRIMARY KEY(worker,session));
CREATE TABLE IF NOT EXISTS batches(id TEXT PRIMARY KEY, worker TEXT, session TEXT, poll TEXT, state TEXT, started REAL, deadline REAL, digest TEXT, UNIQUE(worker,session,poll));
CREATE TABLE IF NOT EXISTS fair(profile TEXT,tenant TEXT,finish REAL,PRIMARY KEY(profile,tenant));
CREATE TABLE IF NOT EXISTS vt(profile TEXT PRIMARY KEY,value REAL);
CREATE TABLE IF NOT EXISTS cache_inventory(worker TEXT PRIMARY KEY, session TEXT, seen REAL, report TEXT);
CREATE TABLE IF NOT EXISTS inventory(worker TEXT PRIMARY KEY, session TEXT, seen REAL, report TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS maintenance(worker TEXT PRIMARY KEY, drained INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ops_events(id TEXT PRIMARY KEY, ts REAL, worker TEXT, action TEXT, reason TEXT, actor TEXT);
CREATE TABLE IF NOT EXISTS batch_perf_context(lease TEXT PRIMARY KEY, device_key TEXT, profile TEXT, shape TEXT, batch_size INTEGER);
CREATE TABLE IF NOT EXISTS perf_samples(lease TEXT PRIMARY KEY, device_key TEXT, profile TEXT, shape TEXT, batch_size INTEGER, measured REAL, seconds REAL);
CREATE TABLE IF NOT EXISTS hardware_faults(id TEXT PRIMARY KEY, source TEXT, event_id TEXT, digest TEXT, scope TEXT, target TEXT, code TEXT, severity TEXT, status TEXT, detail TEXT, opened REAL, closed REAL, closed_by TEXT, close_reason TEXT, UNIQUE(source,event_id));
CREATE TABLE IF NOT EXISTS hardware_receipts(source TEXT,event_id TEXT,digest TEXT,incident TEXT,PRIMARY KEY(source,event_id));
CREATE INDEX IF NOT EXISTS idx_hardware_faults_open ON hardware_faults(status,scope,target);
CREATE TABLE IF NOT EXISTS monitor_samples(node TEXT,bucket INTEGER,ts REAL,slots INTEGER,online INTEGER,available INTEGER,quarantined INTEGER,drained INTEGER,telemetry_count INTEGER,total_mib INTEGER,free_mib INTEGER,mean_util REAL,max_temp REAL,queued INTEGER,running INTEGER,PRIMARY KEY(node,bucket));
CREATE INDEX IF NOT EXISTS idx_monitor_bucket ON monitor_samples(bucket);
CREATE TABLE IF NOT EXISTS job_events(job TEXT, lease TEXT, seq INTEGER, content TEXT, bytes INTEGER, PRIMARY KEY(job,seq));
CREATE TABLE IF NOT EXISTS llm_stats(job TEXT PRIMARY KEY, tenant TEXT, profile TEXT, worker TEXT, prompt_tokens INTEGER, completion_tokens INTEGER, wall REAL, ttft REAL, measured REAL);
CREATE INDEX IF NOT EXISTS idx_llm_tenant ON llm_stats(tenant,measured);
CREATE TABLE IF NOT EXISTS route_decisions(lease TEXT PRIMARY KEY, ts REAL, tenant TEXT, profile TEXT, worker TEXT, recommended TEXT, reason TEXT, predicted_p90 REAL, predicted_cost REAL, target_remaining REAL);
CREATE INDEX IF NOT EXISTS idx_perf_age ON perf_samples(measured);
CREATE INDEX IF NOT EXISTS idx_perf_match ON perf_samples(profile,shape,batch_size,measured);
CREATE INDEX IF NOT EXISTS idx_perf_key ON perf_samples(device_key,profile,shape,batch_size,measured);
CREATE INDEX IF NOT EXISTS idx_route_ts ON route_decisions(ts);
CREATE TABLE IF NOT EXISTS hub_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_jobs_queue ON jobs(profile,status,vfinish,created,id);
CREATE INDEX IF NOT EXISTS idx_jobs_tenant_active ON jobs(tenant,status);
CREATE INDEX IF NOT EXISTS idx_jobs_tenant_day ON jobs(tenant,day,status);
CREATE INDEX IF NOT EXISTS idx_jobs_day_worker ON jobs(day,worker,status);
CREATE INDEX IF NOT EXISTS idx_jobs_status_deadline ON jobs(status,queue_deadline);
CREATE INDEX IF NOT EXISTS idx_jobs_status_ended ON jobs(status,ended);
CREATE INDEX IF NOT EXISTS idx_jobs_lease ON jobs(lease,status);
CREATE INDEX IF NOT EXISTS idx_jobs_result_expiry ON jobs(result_expires) WHERE result IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_jobs_active_tenant ON jobs(status,tenant);
CREATE INDEX IF NOT EXISTS idx_org_active ON jobs(organization,status);
CREATE INDEX IF NOT EXISTS idx_org_daily ON jobs(organization,day,status);
CREATE INDEX IF NOT EXISTS idx_peers_health ON peers(state,seen);
CREATE INDEX IF NOT EXISTS idx_batches_deadline ON batches(state,deadline);
CREATE INDEX IF NOT EXISTS idx_ops_events_ts ON ops_events(ts);
"""

BROKER_DDL="""CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,tenant TEXT,idempotency TEXT,hash TEXT,payload TEXT,shape TEXT,bytes INTEGER,units INTEGER,status TEXT,created REAL,day INTEGER,result TEXT,error TEXT,started REAL,ended REAL,UNIQUE(tenant,idempotency));"""

class SchemaRejected(ValueError):
    """Database layout differs from an allowed application schema."""

def _catalog(c):
    return frozenset(tuple(row) for row in c.execute(
        "SELECT type,name,tbl_name,sql FROM main.sqlite_schema"
    ))

@functools.lru_cache(maxsize=2)
def expected_catalog(kind):
    require_sqlite()
    ddl={"hub":HUB_DDL,"broker":BROKER_DDL}[kind]
    with sqlite3.connect(":memory:") as reference:
        reference.executescript(ddl)
        catalog=_catalog(reference)
    reference.close()
    return catalog

def check_schema(connection,kind,allow_partial=False):
    expected=expected_catalog(kind)
    try:
        actual=_catalog(connection)
    except sqlite3.DatabaseError as exc:
        raise SchemaRejected("SQLite schema could not be safely read") from exc
    if not actual.issubset(expected):
        raise SchemaRejected("unexpected SQLite schema objects or definitions")
    if actual!=expected:
        # New empty file is allowed at startup; old ledgers may lack explicit
        # indexes that static DDL can rebuild, but missing tables or autoindexes
        # in a nonempty ledger are never silently recreated.
        required=frozenset(row for row in expected if row[0]=="table" or row[3] is None)
        if not allow_partial or (actual and not required.issubset(actual)):
            raise SchemaRejected("incomplete SQLite schema")
    return True

def _authorize(action,first,second,database,source):
    # No application query needs these features. SQLite authorization is
    # advisory defense against SQL routes, not a parser sandbox.
    forbidden={sqlite3.SQLITE_CREATE_VTABLE,sqlite3.SQLITE_DROP_VTABLE,
               sqlite3.SQLITE_ATTACH,sqlite3.SQLITE_DETACH,
               sqlite3.SQLITE_CREATE_TRIGGER,sqlite3.SQLITE_CREATE_TEMP_TRIGGER,
               sqlite3.SQLITE_CREATE_VIEW,sqlite3.SQLITE_CREATE_TEMP_VIEW,
               sqlite3.SQLITE_CREATE_TEMP_TABLE,sqlite3.SQLITE_CREATE_TEMP_INDEX}
    if action in forbidden or source:
        return sqlite3.SQLITE_DENY
    if action==sqlite3.SQLITE_FUNCTION and (second or "").lower()=="load_extension":
        return sqlite3.SQLITE_DENY
    if action==sqlite3.SQLITE_PRAGMA:
        name=(first or "").lower()
        if name not in {"journal_mode","synchronous","integrity_check","table_info","trusted_schema"}:
            return sqlite3.SQLITE_DENY
        if name=="trusted_schema" and second is not None:
            return sqlite3.SQLITE_DENY
        if name=="journal_mode" and second is not None and second.lower() not in {"wal","delete"}:
            return sqlite3.SQLITE_DENY
        if name=="synchronous" and second is not None and second.lower()!="full":
            return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK

def connect_checked(path,kind,allow_partial=False,**kwargs):
    require_sqlite()
    c=sqlite3.connect(path,**kwargs)
    try:
        # Before reading any stored schema. No silent fallback if trusted_schema
        # is absent or not enforced; Python 3.12+ exposes the optional defensive flag.
        c.execute("PRAGMA trusted_schema=OFF")
        if c.execute("PRAGMA trusted_schema").fetchone()!=(0,):
            raise SchemaRejected("SQLite trusted_schema=OFF unavailable")
        if hasattr(c,"setconfig") and hasattr(sqlite3,"SQLITE_DBCONFIG_DEFENSIVE"):
            c.setconfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE,True)
            if not c.getconfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE):
                raise SchemaRejected("SQLite defensive mode unavailable")
        if hasattr(c,"enable_load_extension"):
            try:c.enable_load_extension(False)
            except sqlite3.NotSupportedError:pass  # build has no extension loading support
        c.set_authorizer(_authorize)
        check_schema(c,kind,allow_partial)
        return c
    except Exception:
        c.close()
        raise

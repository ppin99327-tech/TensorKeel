"""PostgreSQL state storage, fresh or explicitly bounded idle primary reuse.
Serializes the current v0.6 scheduler using database-scoped advisory transaction lock.
No automatic replay of a transaction with unknown commit result.
"""
import re,time,collections,math,sys
class StorageUnavailable(RuntimeError):pass
class DatabaseEncodingError(StorageUnavailable):pass
LOCK_KEY=761529040006

def transport_options(platform=sys.platform,probe=False):
    # libpq connect_timeout only covers connection establishment (per host).
    # TCP keepalive closes an unresponsive peer; Linux TCP_USER_TIMEOUT limits
    # outstanding unacknowledged data. Neither is a general SQL wall clock.
    opts=dict(connect_timeout=3 if probe else 5,target_session_attrs="read-write",
              application_name="gpu-fabric-hub",keepalives=1)
    if platform.startswith(("linux","darwin","freebsd")):
        opts.update(keepalives_idle=5,keepalives_interval=2,keepalives_count=3)
    if platform.startswith("linux"):opts["tcp_user_timeout"]=10000
    return opts

def translate(sql):
    # Only internal static SQL uses '?' placeholders and this exact MAX expression.
    return sql.replace("?","%s").replace("MAX(vt.value,excluded.value)","GREATEST(vt.value,excluded.value)")
def schema(sql):
    # PostgreSQL REAL is float32, unsafe for epoch timestamps.
    return re.sub(r"\bINTEGER\b","BIGINT",re.sub(r"\bREAL\b","DOUBLE PRECISION",sql))
class Row:
    def __init__(self,cols,values):self.cols=cols;self.values=tuple(values)
    def __getitem__(self,k):return self.values[k] if isinstance(k,(int,slice)) else self.values[self.cols.index(k)]
    def __iter__(self):return iter(self.values)
    def keys(self):return list(self.cols)
class Cursor:
    def __init__(self,c):self.c=c
    def cv(self,r):
        return None if r is None else Row([x.name for x in self.c.description],r)
    def fetchone(self):return self.cv(self.c.fetchone())
    def fetchall(self):return [self.cv(r) for r in self.c.fetchall()]
    def __iter__(self):return (self.cv(r) for r in self.c)
    @property
    def rowcount(self):return self.c.rowcount
class PGStore:
    is_postgres=True
    def __init__(self,dsn,connect=None,reuse_seconds=0,monotonic=time.monotonic):
        if not dsn:raise ValueError("PostgreSQL DSN required")
        if type(reuse_seconds) is not int or not 0<=reuse_seconds<=120:raise ValueError("connection reuse seconds must be 0..120")
        if connect is None:
            import psycopg
            connect=psycopg.connect
        self.dsn=dsn;self.connect=connect;self.conn=None;self.idle=None
        self.reuse_seconds=reuse_seconds;self.monotonic=monotonic;self.connected_at=None;self.tainted=False
        self.counters=dict(connect_attempts=0,new_connections=0,reused_connections=0,discarded_connections=0,transactions=0,begin_failures=0,ambiguous_commits=0,readiness_checks=0,readiness_failures=0)
        self.begin_latencies=collections.deque(maxlen=512)
    @property
    def in_transaction(self):return self.conn is not None
    def _dispose(self,c):
        if c is not None:
            self.counters["discarded_connections"]+=1
            try:c.close()
            except Exception:pass
    def _begin(self,probe=False):
        if self.conn is not None:raise RuntimeError("nested transaction")
        start=self.monotonic();self.tainted=False
        try:
            if self.idle is not None:
                c=self.idle;self.idle=None
                if not probe and start-self.connected_at<self.reuse_seconds and not getattr(c,"closed",False):
                    self.conn=c;self.counters["reused_connections"]+=1
                else:self._dispose(c)
            if self.conn is None:
                self.counters["connect_attempts"]+=1
                self.conn=self.connect(self.dsn,autocommit=True,**transport_options(probe=probe))
                self.connected_at=self.monotonic();self.counters["new_connections"]+=1
                # SQL_ASCII connections return raw bytes for TEXT, invalidating
                # policy hash / JSON comparisons and multilingual payloads.
                info=self.conn.info
                if info.parameter_status("server_encoding")!="UTF8" or info.encoding!="utf-8":
                    raise DatabaseEncodingError("GPU Fabric requires UTF8 PostgreSQL database and client encoding")
            # Explicit read-write transaction rejects standby/read-only sessions, including
            # a reused connection after demotion. Cluster-level fencing is still required.
            self.conn.execute("BEGIN READ WRITE")
            self.conn.execute("SET LOCAL synchronous_commit='on'")
            self.conn.execute("SET LOCAL lock_timeout='1s'" if probe else "SET LOCAL lock_timeout='5s'")
            self.conn.execute("SET LOCAL statement_timeout='3s'" if probe else "SET LOCAL statement_timeout='20s'")
            if probe:
                # A fresh writable connection alone is insufficient when the
                # global application lock is unavailable. Probe without queuing.
                if self.conn.execute("SELECT pg_try_advisory_xact_lock(%s)",(LOCK_KEY,)).fetchone()[0] is not True:
                    raise StorageUnavailable("scheduler lock busy")
            else:self.conn.execute("SELECT pg_advisory_xact_lock(%s)",(LOCK_KEY,))
            self.counters["transactions"]+=1;self.begin_latencies.append(max(0,self.monotonic()-start))
        except DatabaseEncodingError:
            self.counters["begin_failures"]+=1;self.close();raise
        except Exception as e:
            self.counters["begin_failures"]+=1;self.close();raise StorageUnavailable("primary unavailable or db transaction lock timeout") from e
    def execute(self,sql,params=()):
        if sql=="BEGIN IMMEDIATE":self._begin();return
        if sql in ("COMMIT","ROLLBACK"):
            if self.conn is None:return
            c=self.conn;success=False
            try:c.execute(sql);success=True
            except Exception as e:
                if sql=="COMMIT":self.counters["ambiguous_commits"]+=1
                raise StorageUnavailable("database transaction outcome uncertain; use idempotency key on retry") from e
            finally:
                self.conn=None
                if success and not self.tainted and self.reuse_seconds and self.monotonic()-self.connected_at<self.reuse_seconds and not getattr(c,"closed",False):
                    self.idle=c
                else:self._dispose(c)
            return
        if self.conn is None:raise RuntimeError("query without transaction")
        try:return Cursor(self.conn.execute(translate(sql),params))
        except Exception as e:
            self.tainted=True
            raise StorageUnavailable("database operation failed; transaction will not be replayed") from e
    def executescript(self,sql):
        self.execute("BEGIN IMMEDIATE")
        try:
            for stmt in schema(sql).split(";"):
                if stmt.strip():self.execute(stmt)
            self.execute("COMMIT")
        except Exception:
            if self.in_transaction:self.execute("ROLLBACK")
            raise
    def now(self):
        return float(self.execute("SELECT EXTRACT(EPOCH FROM clock_timestamp()) AS epoch").fetchone()[0])
    def stats(self):
        xs=sorted(self.begin_latencies)
        return {"mode":"postgres","reuse_seconds":self.reuse_seconds,"idle_connections":int(self.idle is not None),"active_connections":int(self.conn is not None),"begin_samples":len(xs),"begin_p95_ms":round(xs[math.ceil(.95*len(xs))-1]*1000,3) if xs else None,**self.counters}
    def close(self):
        c,idle=self.conn,self.idle;self.conn=self.idle=None
        self._dispose(c);self._dispose(idle)
    def ready(self):
        # Fresh primary discovery, bounded non-waiting scheduler lock.
        # NOT synchronous quorum health proof; never writes the ledger.
        self.counters["readiness_checks"]+=1
        if self.in_transaction:
            self.counters["readiness_failures"]+=1
            return False
        try:
            self._begin(probe=True)
            p=self.execute("SELECT NOT pg_is_in_recovery()").fetchone()[0]
            # The probe has no ledger writes; release the advisory transaction
            # lock by rollback instead of recording an ambiguous commit.
            self.execute("ROLLBACK")
            if p is True:return True
        except StorageUnavailable:
            pass
        finally:
            # Do not leave a probe transaction or stale idle socket behind.
            # Closing rolls back any unknown/uncommitted read-only probe;
            # no automatic replay or extra SQL on the failed network.
            self.close()
        self.counters["readiness_failures"]+=1
        return False

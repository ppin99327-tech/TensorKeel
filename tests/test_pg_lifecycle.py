import contextlib
import unittest,tempfile,sqlite3,os,threading,time,socket,sys
from pathlib import Path
from pgstore import PGStore,StorageUnavailable,DatabaseEncodingError,transport_options,LOCK_KEY
from hub import Hub,Policy,WorkerPolicy

class FixtureInfo:
    encoding="utf-8"
    def parameter_status(self,name):return "UTF8"
class Fake:
    info=FixtureInfo()
    def __init__(self,fail=None):self.closed=False;self.fail=fail;self.sql=[]
    def execute(self,q,parameters=()):
        self.sql.append(q)
        if self.closed or self.fail==q:raise RuntimeError("fixture connection lost")
        return self
    def close(self):self.closed=True

class ConnectionReuse(unittest.TestCase):
    def test_non_utf8_rejected_before_any_ledger_operation(self):
        for server,client in (("SQL_ASCII","ascii"),("UTF8","latin-1"),("LATIN1","utf-8")):
            with self.subTest(server=server,client=client):
                c=Fake();c.info=FixtureInfo();c.info.encoding=client;c.info.parameter_status=lambda _:server
                p=PGStore("fixture",connect=lambda *a,**kw:c)
                with self.assertRaisesRegex(DatabaseEncodingError,"requires UTF8"):p.execute("BEGIN IMMEDIATE")
                self.assertEqual(c.sql,[]);self.assertTrue(c.closed);self.assertFalse(p.in_transaction)
    def test_bounded_reuse_and_lifetime(self):
        clock=[10.0];connections=[]
        def connect(*a,**kw):
            c=Fake();connections.append(c);return c
        p=PGStore("fixture",connect=connect,reuse_seconds=30,monotonic=lambda:clock[0])
        for _ in range(500):
            p.execute("BEGIN IMMEDIATE");p.execute("SELECT 1");p.execute("COMMIT")
        self.assertEqual(len(connections),1)
        self.assertEqual(p.stats()["reused_connections"],499)
        self.assertEqual(p.stats()["transactions"],500)
        self.assertEqual(connections[0].sql.count("BEGIN READ WRITE"),500)
        self.assertEqual(connections[0].sql.count("SET LOCAL synchronous_commit='on'"),500)
        self.assertFalse(p.in_transaction);self.assertEqual(p.stats()["idle_connections"],1)
        clock[0]+=31;p.execute("BEGIN IMMEDIATE");p.execute("ROLLBACK")
        self.assertTrue(connections[0].closed);self.assertEqual(len(connections),2)
        p.close();self.assertTrue(connections[1].closed)
    def test_reused_primary_demoted_no_silent_replay(self):
        cs=[]
        def connect(*a,**kw):
            c=Fake();cs.append(c);return c
        p=PGStore("fixture",connect=connect,reuse_seconds=30)
        p.execute("BEGIN IMMEDIATE");p.execute("COMMIT")
        cs[0].fail="BEGIN READ WRITE"
        with self.assertRaises(StorageUnavailable):p.execute("BEGIN IMMEDIATE")
        self.assertTrue(cs[0].closed);self.assertEqual(len(cs),1);self.assertFalse(p.in_transaction)
        # A separate application request may reconnect.
        p.execute("BEGIN IMMEDIATE");p.execute("COMMIT");self.assertEqual(len(cs),2);p.close()
    def test_tainted_query_and_ambiguous_commit_discard(self):
        cs=[]
        def connect(*a,**kw):
            c=Fake();cs.append(c);return c
        p=PGStore("fixture",connect=connect,reuse_seconds=30)
        p.execute("BEGIN IMMEDIATE");cs[0].fail="SELECT bad"
        with self.assertRaises(StorageUnavailable):p.execute("SELECT bad")
        p.execute("ROLLBACK");self.assertTrue(cs[0].closed)
        p.execute("BEGIN IMMEDIATE");cs[1].fail="COMMIT"
        with self.assertRaises(StorageUnavailable):p.execute("COMMIT")
        self.assertEqual(cs[1].sql.count("COMMIT"),1);self.assertTrue(cs[1].closed);self.assertEqual(p.stats()["ambiguous_commits"],1)
        self.assertFalse(p.in_transaction);p.close()
    def test_closed_idle_is_not_reused(self):
        cs=[]
        def connect(*a,**kw):
            c=Fake();cs.append(c);return c
        p=PGStore("fixture",connect=connect,reuse_seconds=30)
        p.execute("BEGIN IMMEDIATE");p.execute("COMMIT");cs[0].close()
        p.execute("BEGIN IMMEDIATE");p.execute("COMMIT");self.assertEqual(len(cs),2);p.close()

class ProbeFake(Fake):
    def __init__(self,locked=True,primary=True,fail=None):
        super().__init__(fail);self.locked=locked;self.primary=primary;self.description=[type("Column",(),{"name":"value"})()]
    def execute(self,q,parameters=()):
        super().execute(q,parameters)
        self.value=self.locked if "pg_try_advisory_xact_lock" in q else self.primary
        return self
    def fetchone(self):return (self.value,)

class ReadinessSafety(unittest.TestCase):
    def test_transport_options_linux_and_nonlinux(self):
        linux=transport_options("linux")
        self.assertEqual(linux["tcp_user_timeout"],10000)
        self.assertEqual((linux["keepalives_idle"],linux["keepalives_interval"],linux["keepalives_count"]),(5,2,3))
        self.assertEqual(linux["connect_timeout"],5)
        self.assertEqual(transport_options("linux",True)["connect_timeout"],3)
        self.assertNotIn("tcp_user_timeout",transport_options("win32"))
    def test_probe_disposes_idle_reconnects_and_no_blocking_distributed_lock(self):
        cs=[];kwargs=[]
        def connect(*a,**kw):
            c=ProbeFake();cs.append(c);kwargs.append(kw);return c
        p=PGStore("fixture",connect=connect,reuse_seconds=30)
        p.execute("BEGIN IMMEDIATE");p.execute("COMMIT")
        self.assertTrue(p.ready())
        self.assertEqual(len(cs),2);self.assertTrue(cs[0].closed);self.assertTrue(cs[1].closed)
        self.assertEqual(kwargs[1]["connect_timeout"],3)
        self.assertIn("SELECT pg_try_advisory_xact_lock(%s)",cs[1].sql)
        self.assertNotIn("SELECT pg_advisory_xact_lock(%s)",cs[1].sql)
        self.assertIsNone(p.idle);self.assertFalse(p.in_transaction)
    def test_busy_or_standby_probe_fails_closed_no_replay(self):
        for c in (ProbeFake(locked=False),ProbeFake(primary=False),ProbeFake(fail="BEGIN READ WRITE")):
            p=PGStore("fixture",connect=lambda *a,**kw:c,reuse_seconds=30)
            self.assertFalse(p.ready());self.assertTrue(c.closed)
            self.assertEqual(p.stats()["readiness_failures"],1)
            self.assertEqual(p.stats()["connect_attempts"],1)
            self.assertFalse(p.in_transaction);self.assertIsNone(p.idle)
    def test_active_transaction_never_discarded_by_readiness(self):
        c=ProbeFake();p=PGStore("fixture",connect=lambda *a,**kw:c)
        p.execute("BEGIN IMMEDIATE")
        self.assertFalse(p.ready());self.assertTrue(p.in_transaction);self.assertFalse(c.closed)
        p.execute("ROLLBACK")
    def test_hub_local_lock_probe_does_not_queue(self):
        hub=Hub.__new__(Hub);hub.lock=threading.RLock()
        held=threading.Event();release=threading.Event()
        def transaction():
            with hub.lock:held.set();release.wait(3)
        t=threading.Thread(target=transaction);t.start();self.assertTrue(held.wait(2))
        try:
            start=time.monotonic();self.assertFalse(hub.ready());self.assertLess(time.monotonic()-start,0.7)
        finally:release.set();t.join()

def h(p,revision="v014"):
    return Hub(str(p),{"t":Policy(1,10,1000000,1000,("matmul",))},{"w":WorkerPolicy("n","demo-cpu-w","matmul",1000000,1)},config_revision=revision)
class AtomicBootstrap(unittest.TestCase):
    def test_fenced_incompatible_db_not_modified(self):
        for field,value,revision in (("dr_guard","pending:test","v014"),("schema_version","999","v014"),("unused","x","other")):
            with self.subTest(field=field),tempfile.TemporaryDirectory() as d:
                db=Path(d)/"state";a=h(db);a.close()
                with contextlib.closing(sqlite3.connect(db)) as c, c:
                    c.execute("DROP INDEX idx_jobs_queue")
                    c.execute("INSERT INTO hub_meta VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(field,value))
                with self.assertRaises(ValueError):h(db,revision)
                with contextlib.closing(sqlite3.connect(db)) as c, c:self.assertIsNone(c.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_jobs_queue'").fetchone())
    def test_partial_ddl_rollback_and_lock_released(self):
        with tempfile.TemporaryDirectory() as d:
            db=Path(d)/"state"
            with contextlib.closing(sqlite3.connect(db)) as c, c:
                c.execute("CREATE TABLE jobs(id TEXT PRIMARY KEY)")
            for _ in range(2):
                with self.assertRaises(ValueError):h(db)
                with contextlib.closing(sqlite3.connect(db)) as c, c:
                    self.assertIsNone(c.execute("SELECT 1 FROM sqlite_master WHERE name='peers'").fetchone())

@unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"real PostgreSQL DSN absent")
class RealPostgresConnection(unittest.TestCase):
    def test_readiness_fresh_connection_and_real_advisory_lock(self):
        import psycopg
        dsn=os.environ["GPU_FABRIC_TEST_PG_DSN"];p=PGStore(dsn,reuse_seconds=30)
        try:
            p.execute("BEGIN IMMEDIATE");pid=p.execute("SELECT pg_backend_pid() AS pid").fetchone()[0]
            if sys.platform.startswith("linux"):
                fd=p.conn.pgconn.socket
                with socket.fromfd(fd,socket.AF_INET,socket.SOCK_STREAM) as sock:
                    self.assertEqual(sock.getsockopt(socket.IPPROTO_TCP,socket.TCP_USER_TIMEOUT),10000)
                    self.assertEqual(sock.getsockopt(socket.IPPROTO_TCP,socket.TCP_KEEPIDLE),5)
            p.execute("COMMIT")
            with psycopg.connect(dsn,autocommit=True) as blocker:
                blocker.execute("SELECT pg_advisory_lock(%s)",(LOCK_KEY,))
                start=time.monotonic();self.assertFalse(p.ready());self.assertLess(time.monotonic()-start,3)
                blocker.execute("SELECT pg_advisory_unlock(%s)",(LOCK_KEY,))
            self.assertTrue(p.ready());self.assertIsNone(p.idle)
            p.execute("BEGIN IMMEDIATE");self.assertNotEqual(pid,p.execute("SELECT pg_backend_pid() AS pid").fetchone()[0]);p.execute("COMMIT")
        finally:p.close()
    def test_idle_connection_terminated_reconnect_next_request(self):
        import psycopg
        # Only run in isolated CI/disposable DB; this terminates the test-created session.
        dsn=os.environ["GPU_FABRIC_TEST_PG_DSN"];p=PGStore(dsn,reuse_seconds=30)
        try:
            p.execute("BEGIN IMMEDIATE")
            pid=p.execute("SELECT pg_backend_pid() AS pid").fetchone()[0];p.execute("COMMIT")
            p.execute("BEGIN IMMEDIATE");self.assertEqual(pid,p.execute("SELECT pg_backend_pid() AS pid").fetchone()[0]);p.execute("COMMIT")
            with psycopg.connect(dsn,autocommit=True) as c:
                self.assertTrue(c.execute("SELECT pg_terminate_backend(%s,5000)",(pid,)).fetchone()[0])
            try:p.execute("BEGIN IMMEDIATE")
            except StorageUnavailable:p.execute("BEGIN IMMEDIATE")
            self.assertNotEqual(pid,p.execute("SELECT pg_backend_pid() AS pid").fetchone()[0]);p.execute("COMMIT")
        finally:p.close()

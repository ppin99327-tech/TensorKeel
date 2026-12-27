import os,secrets,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from pg_disaster import TABLES,COLUMNS,UNIQUE,db_params,key_file,canonical,mac,storage_fingerprint
from storage import PosixStore

class PGDisasterBoundary(unittest.TestCase):
    def test_reviewed_schema_complete(self):
        self.assertEqual(len(TABLES),19)
        self.assertEqual(dict((n,t) for n,t,_ in COLUMNS["jobs"])["units"],"bigint")
        self.assertIn(("u",("tenant","idem")),UNIQUE["jobs"])
    def test_strong_private_key(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"key";p.write_bytes(secrets.token_bytes(32));p.chmod(0o600)
            k=key_file(p);self.assertEqual(len(k),32)
            self.assertEqual(mac(k,{"b":2,"a":1}),mac(k,{"a":1,"b":2}))
            self.assertNotEqual(mac(k,{"a":1}),mac(k,{"a":2}))
            with self.assertRaises(ValueError):mac(b"short",{})
            p.chmod(0o644)
            with self.assertRaises(ValueError):key_file(p)
            p.chmod(0o600);p.write_bytes(b"short")
            with self.assertRaises(ValueError):key_file(p)
    def test_posix_location_fingerprint_independent_of_logical_name(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            source=PosixStore(p/"source","logical")
            alt=PosixStore(p/"source","other")
            recovery=PosixStore(p/"recovery","logical")
            self.assertEqual(storage_fingerprint(source),storage_fingerprint(alt))
            self.assertNotEqual(storage_fingerprint(source),storage_fingerprint(recovery))
            self.assertIsNone(storage_fingerprint(None))
    def test_database_params_and_ambient_options(self):
        try:import psycopg
        except ImportError:self.skipTest("PG optional dependency absent")
        dsn="postgresql://test:fixture@127.0.0.1:5432/ledger?sslmode=require"
        with patch.dict(os.environ,{},clear=True):
            self.assertEqual(db_params(dsn)["dbname"],"ledger")
            for bad in ("dbname=ledger","postgresql://test:fixture@127.0.0.1:5432/ledger",
                        dsn+"&options=-csearch_path=x","postgresql://test:fixture@one,two:5432/ledger?sslmode=require"):
                with self.subTest(bad=bad),self.assertRaises(ValueError):db_params(bad)
            with patch.dict(os.environ,{"PGOPTIONS":"-csearch_path=untrusted"}):
                with self.assertRaisesRegex(ValueError,"clean operator environment"):db_params(dsn)

class LedgerIntegrityBoundary(unittest.TestCase):
    """SQLite-backed scalar fixtures test canonical framing only, not PG locks."""
    def test_digest_binds_all_rows_and_context(self):
        import contextlib,sqlite3
        from pg_disaster import ledger_hmac,SEAL_KEY
        from sqlite_security import HUB_DDL
        db=sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript(HUB_DDL)
        db.execute("INSERT INTO jobs(id,tenant,idem,status,result,cost) VALUES('one','tenant-a','a','succeeded','[1]',1.5)")
        db.execute("INSERT INTO peers(id,state) VALUES('worker-a','quarantined')")
        db.execute("INSERT INTO hub_meta VALUES('schema_version','1')")
        class Adapter:
            @contextlib.contextmanager
            def cursor(self,name):
                cur=db.cursor()
                class Proxy:
                    def execute(self,q):cur.execute(q.replace("public.","").replace('COLLATE "C"',"COLLATE BINARY"))
                    def __iter__(self):return iter(cur)
                try:yield Proxy()
                finally:cur.close()
        a=Adapter();key=b'a'*32;ctx={"database":"target","oid":123}
        seal=lambda:ledger_hmac(a,key,"pending-promotion",ctx,(SEAL_KEY,))
        original=seal()
        db.execute("INSERT INTO hub_meta VALUES(?,?)",(SEAL_KEY,original))
        self.assertEqual(seal(),original)
        for forward,reverse in [
            ("UPDATE jobs SET tenant='tenant-b'","UPDATE jobs SET tenant='tenant-a'"),
            ("UPDATE jobs SET result='[2]'","UPDATE jobs SET result='[1]'"),
            ("UPDATE jobs SET idem='b'","UPDATE jobs SET idem='a'"),
            ("UPDATE peers SET state='offline'","UPDATE peers SET state='quarantined'"),
            ("INSERT INTO ops_events(id,actor) VALUES('fixture','db-edit')","DELETE FROM ops_events"),
        ]:
            with self.subTest(forward=forward):
                db.execute(forward);self.assertNotEqual(seal(),original)
                db.execute(reverse);self.assertEqual(seal(),original)
        self.assertNotEqual(ledger_hmac(a,key,"source-snapshot",ctx,(SEAL_KEY,)),original)
        self.assertNotEqual(ledger_hmac(a,key,"pending-promotion",dict(ctx,oid=456),(SEAL_KEY,)),original)
        self.assertNotEqual(ledger_hmac(a,b'b'*32,"pending-promotion",ctx,(SEAL_KEY,)),original)

# Explicitly disposable test DB admin; never infer this from the general Hub DSN.
@unittest.skipUnless(os.environ.get("GF_DR_INTEGRITY_ADMIN") and os.environ.get("GF_DR_INTEGRITY_BIN"),"disposable real PG DR fixture not configured")
class RealLedgerIntegrity(unittest.TestCase):
    def test_source_content_and_pending_promotion_seals(self):
        import shutil,time,uuid,psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo
        import pg_disaster as dr
        from hub import Hub,Policy,WorkerPolicy
        from broker import CPUBackend
        admin=os.environ["GF_DR_INTEGRITY_ADMIN"];bin_dir=os.environ["GF_DR_INTEGRITY_BIN"]
        self.assertEqual(dr.db_params(admin)["host"],"127.0.0.1")
        self.assertEqual(dr.db_params(admin)["dbname"],"postgres")
        names=["gf_seal_"+uuid.uuid4().hex[:12] for _ in range(4)]
        roles=[]
        def create(n):
            role=n+"_owner";pw=secrets.token_hex(32)
            with psycopg.connect(admin,autocommit=True) as c:
                c.execute(sql.SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD {}").format(sql.Identifier(role),sql.Literal(pw)))
                roles.append(role)
                c.execute(sql.SQL("CREATE DATABASE {} OWNER {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(n),sql.Identifier(role)))
            return make_conninfo(admin,dbname=n,user=role,password=pw)
        with tempfile.TemporaryDirectory() as d:
            try:
                src,target,bad,legacy=map(create,names)
                policy={t:Policy(1,100,1000000,1000,("matmul",),wait_seconds=300) for t in ("a","b")}
                workers={"w":WorkerPolicy("node","demo-cpu-w","matmul",1000000,1)}
                def make_hub(dsn):return Hub("",policy,workers,pg_dsn=dsn)
                h=make_hub(src)
                try:
                    session=str(uuid.uuid4());h.register("w",session,"demo-cpu-w")
                    task={"op":"matmul","a":[[2]],"b":[[3]]}
                    j=h.submit("a","matmul",task,"same-idem")
                    b=h.claim("w",session,"poll")
                    h.finish("w",session,b["lease"],[{"id":j,"status":"succeeded","result":CPUBackend().batch([task])[0]}],.1)
                    self.assertEqual(h.get("a",j)["result"],[[6]])
                    self.assertIsNone(h.get("b",j))
                finally:h.close()
                key=secrets.token_bytes(32);archive=Path(d)/"archive"
                m=dr.backup(src,archive,key,bin_dir)
                self.assertEqual(m["format"],dr.FORMAT)
                # Compatibility: authenticate a pre-v2 archive with the exact
                # v1 field set, then seal the restored pending target.
                old=Path(d)/"legacy";shutil.copytree(archive,old)
                old_manifest=dict(m,format=dr.LEGACY_FORMAT);old_manifest.pop("table_content_hmac")
                (old/"manifest.json").write_bytes(dr.canonical({"manifest":old_manifest,"hmac_sha256":dr.mac(key,old_manifest)}))
                old_result=dr.restore(old,legacy,key,bin_dir)
                self.assertFalse(old_result["source_row_integrity_verified"])
                with psycopg.connect(legacy) as c:self.assertIn(dr.SEAL_KEY,dr.meta(c))
                self.assertTrue(dr.abort(old,legacy,key,bin_dir,confirm_target_stopped=True)["aborted"])
                def mutate(dsn,new):
                    with psycopg.connect(dsn,autocommit=True) as c:c.execute("UPDATE jobs SET tenant=%s WHERE id=%s",(new,j))
                original=dr.call_tool
                def changed(*args,**kwargs):
                    out=original(*args,**kwargs)
                    if args[1]=="pg_restore" and "--single-transaction" in args[2]:mutate(bad,"b")
                    return out
                with patch.object(dr,"call_tool",side_effect=changed):
                    with self.assertRaisesRegex(ValueError,"row content"):dr.restore(archive,bad,key,bin_dir)
                with psycopg.connect(bad) as c:self.assertEqual(dr.meta(c)["dr_guard"],"restoring:"+m["id"])
                r=dr.restore(archive,target,key,bin_dir)
                self.assertTrue(r["source_row_integrity_verified"])
                print("disposable one-job logical restore elapsed_s:",r["restore_elapsed_s"],flush=True)
                # Verify actual relation lock blocks ordinary SQL writers.
                with psycopg.connect(target) as c:
                    dr.lock(c);dr.lock_ledger(c)
                    with psycopg.connect(target,autocommit=True) as other:
                        other.execute("SET lock_timeout='100ms'")
                        with self.assertRaises(psycopg.errors.LockNotAvailable):
                            other.execute("UPDATE jobs SET tenant='b'")
                # Real simulated source fence; no active Hub/worker processes.
                with psycopg.connect(admin,autocommit=True) as c:
                    c.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(sql.Identifier(names[0])))
                    c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=%s",(names[0],))
                ev=dict(backup_id=m["id"],restore_id=r["restore_id"],source_database=names[0],target_database=names[1],operator="fixture",reference="local source connection fence",isolated_at=time.time(),api_stopped=True,workers_stopped=True,db_write_fenced=True,credentials_rotated=True)
                mutate(target,"b")
                with self.assertRaisesRegex(ValueError,"integrity seal"):dr.promote(archive,target,key,bin_dir,ev)
                with psycopg.connect(target) as c:self.assertEqual(dr.meta(c)["dr_guard"],"pending:"+m["id"])
                mutate(target,"a")
                with psycopg.connect(target,autocommit=True) as c:
                    seal=dr.meta(c)[dr.SEAL_KEY]
                    c.execute("DELETE FROM hub_meta WHERE k=%s",(dr.SEAL_KEY,))
                with self.assertRaisesRegex(ValueError,"integrity seal"):dr.promote(archive,target,key,bin_dir,ev)
                with psycopg.connect(target,autocommit=True) as c:c.execute("INSERT INTO hub_meta VALUES(%s,%s)",(dr.SEAL_KEY,seal))
                self.assertTrue(dr.promote(archive,target,key,bin_dir,ev)["promoted"])
                h=make_hub(target)
                try:
                    self.assertIsNone(h.get("b",j))
                    self.assertEqual(h.get("a",j)["result"],[[6]])
                    self.assertEqual(h.submit("a","matmul",task,"same-idem"),j)
                    self.assertNotEqual(h.submit("b","matmul",task,"same-idem"),j)
                finally:h.close()
                with psycopg.connect(target) as c:
                    self.assertNotIn(dr.SEAL_KEY,dr.meta(c))
                    self.assertEqual(c.execute("SELECT count(*) FROM ops_events WHERE action='dr_promoted'").fetchone(),(1,))
            finally:
                with psycopg.connect(admin,autocommit=True) as c:
                    for n in names:c.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(n)))
                    for role in roles:c.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))

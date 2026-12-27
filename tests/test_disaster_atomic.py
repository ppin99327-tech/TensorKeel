import contextlib
import json,os,sqlite3,subprocess,sys,tempfile,time,unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
import disaster
from disaster import audit,backup,promote,restore,verify
from storage import PosixStore
from broker import BrokerError
from test_storage_dr import h,lease,finish,P

class AtomicDisaster(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.d=Path(self.temp.name);self.db=self.d/"source";self.bak=self.d/"backup";self.dest=self.d/"restore"
        self.st=PosixStore(self.d/"source-objects",identity="pool")
        hub=h(str(self.db),self.st)
        try:
            self.s,self.j,l=lease(hub,"done");finish(hub,self.s,self.j,l)
            self.j2=hub.submit("t","matmul",P,"unknown")
            self.ref=json.loads(hub.db.execute("SELECT result_ref FROM jobs WHERE id=?",(self.j,)).fetchone()[0])
            hub.db.execute("UPDATE peers SET state='quarantined' WHERE id='w'")
        finally:hub.close()
        self.m=backup(self.db,self.bak,self.st)
        self.targetst=PosixStore(self.d/"target-objects",identity="pool")
    def test_atomic_failure_before_publication(self):
        with patch("disaster._fence_staging",side_effect=RuntimeError("failure")):
            with self.assertRaises(RuntimeError):restore(self.bak,self.dest,self.targetst)
        self.assertFalse(self.dest.exists());self.assertFalse(list(self.d.glob(".restore.restore-*")))
        restore(self.bak,self.dest,self.targetst)
        with self.assertRaises(ValueError):h(str(self.dest),self.targetst)
    def test_actual_process_crash_before_and_after_link(self):
        script="""
import os,sys,disaster
from storage import PosixStore
real=disaster.os.link
def kill(a,b,*args,**kw):
    if str(b)==sys.argv[2]:
        if sys.argv[4]=='after':real(a,b,*args,**kw)
        os._exit(73)
    return real(a,b,*args,**kw)
disaster.os.link=kill
disaster.restore(sys.argv[1],sys.argv[2],PosixStore(sys.argv[3],identity='pool'))
"""
        for stage in ("before","after"):
            target=self.d/("crash-"+stage)
            p=subprocess.run([sys.executable,"-c",script,str(self.bak),str(target),str(self.targetst.root),stage],timeout=10)
            self.assertEqual(p.returncode,73)
            self.assertEqual(target.exists(),stage=="after")
            if target.exists():
                with self.assertRaises(ValueError):h(str(target),self.targetst)
                with contextlib.closing(sqlite3.connect(target)) as conn, conn:self.assertEqual(conn.execute("SELECT v FROM hub_meta WHERE k='dr_guard'").fetchone()[0],"pending:"+self.m["id"])
    def test_quarantine_and_telemetry_preserved_or_cleared(self):
        restore(self.bak,self.dest,self.targetst);promote(self.dest,self.m["id"],True)
        hub=h(str(self.dest),self.targetst)
        try:
            self.assertEqual(hub.db.execute("SELECT state FROM peers WHERE id='w'").fetchone()[0],"quarantined")
            for table in ("inventory","cache_inventory"):self.assertEqual(hub.db.execute("SELECT count(*) FROM "+table).fetchone()[0],0)
            with self.assertRaises(BrokerError):hub.register("w",self.s,"demo-cpu-w")
            self.assertEqual(hub.get("t",self.j2)["status"],"lost")
        finally:hub.close()
    def test_concurrent_restore_single_winner(self):
        def r():
            try:restore(self.bak,self.dest,self.targetst);return True
            except (FileExistsError,BlockingIOError):return False
        with ThreadPoolExecutor(2) as ex:results=list(ex.map(lambda _:r(),range(2)))
        self.assertEqual(results.count(True),1)
        with self.assertRaises(ValueError):h(str(self.dest),self.targetst)
    def test_existing_target_and_stale_sidecar_untouched(self):
        self.dest.write_bytes(b"not ours")
        with self.assertRaises(FileExistsError):restore(self.bak,self.dest,self.targetst)
        self.assertEqual(self.dest.read_bytes(),b"not ours");self.dest.unlink()
        side=Path(str(self.dest)+"-wal");side.write_bytes(b"stale")
        with self.assertRaises(ValueError):restore(self.bak,self.dest,self.targetst)
        self.assertEqual(side.read_bytes(),b"stale");self.assertFalse(self.dest.exists())
    def test_manifest_and_symlink_sidecar_validation(self):
        m=self.bak/"manifest.json";original=m.read_bytes()
        m.write_bytes(b'{"id":"duplicate",'+original[1:])
        with self.assertRaises(ValueError):verify(self.bak)
        m.write_bytes(original)
        p=self.bak/"objects"/self.ref["key"];alternate=self.d/"copy";alternate.write_bytes(p.read_bytes());p.unlink();p.symlink_to(alternate)
        with self.assertRaises(ValueError):verify(self.bak)
        p.unlink();p.write_bytes(alternate.read_bytes());Path(str(self.bak/"ledger.sqlite")+"-wal").touch()
        with self.assertRaises(ValueError):verify(self.bak)
    def test_corrupted_restore_object_fail_closed(self):
        p=self.bak/"objects"/self.ref["key"];p.write_bytes(b"tampered")
        with self.assertRaises(Exception):restore(self.bak,self.dest,self.targetst)
        self.assertFalse(self.dest.exists())
    def test_fenced_source_cannot_become_new_backup(self):
        restore(self.bak,self.dest,self.targetst)
        with self.assertRaises(ValueError):backup(self.dest,self.d/"bad-backup",self.targetst)
        self.assertFalse((self.d/"bad-backup"/"manifest.json").exists())
    def test_backup_incomplete_object_transmission(self):
        with patch.object(self.st,"get",side_effect=OSError("unavailable")):
            with self.assertRaises(OSError):backup(self.db,self.d/"partial",self.st)
        self.assertFalse((self.d/"partial"/"manifest.json").exists())
        with self.assertRaises(FileNotFoundError):verify(self.d/"partial")
    def test_read_only_audit_and_active_hub_lock(self):
        older=self.st.put("a"*36,b"old");recent=self.st.put("b"*36,b"new")
        p=self.st.root/older["key"];os.utime(p,(1,1))
        strange=self.st.root/"results"/"unrecognized";strange.write_text("x")
        with self.assertRaises(ValueError):audit(self.db,self.st)
        hub=h(str(self.db),self.st)
        try:
            with self.assertRaises(BlockingIOError):audit(self.db,self.st,True)
        finally:hub.close()
        report=audit(self.db,self.st,True)
        self.assertEqual(report["verified"],1)
        self.assertEqual(report["unreferenced_older_than_grace"],[older["key"]])
        self.assertEqual(report["unreferenced_recent"],[recent["key"]])
        self.assertEqual(report["unrecognized"],["results/unrecognized"])
        self.assertTrue(p.exists());self.assertTrue(strange.exists())
        referenced=self.st.root/self.ref["key"];referenced.write_bytes(b"bad")
        self.assertEqual(audit(self.db,self.st,True)["corrupt"],[self.ref["key"]])
        referenced.unlink();self.assertEqual(audit(self.db,self.st,True)["missing"],[self.ref["key"]])

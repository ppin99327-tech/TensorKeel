import unittest,tempfile,os,uuid,io,json,time
from pathlib import Path
from hub import Hub,Policy,WorkerPolicy
from storage import PosixStore,S3Store
from pgstore import StorageUnavailable
from disaster import backup,verify,restore,promote
from broker import BrokerError
P={"op":"matmul","a":[[2]],"b":[[3]]}
def h(db,store=None):return Hub(db,{"t":Policy(1,20,10**8,1000,("matmul",))},{"w":WorkerPolicy("n","demo-cpu-w","matmul",1000000,1)},blob_store=store)
def lease(hub,k):
    s=str(uuid.uuid4());hub.register("w",s,"demo-cpu-w");j=hub.submit("t","matmul",P,k);b=hub.claim("w",s,k);return s,j,b["lease"]
def finish(hub,s,j,l):return hub.finish("w",s,l,[{"id":j,"status":"succeeded","result":[[6]]}],0)
class Store(unittest.TestCase):
    def test_external_objects_tenant_integrity_and_retry(self):
        with tempfile.TemporaryDirectory() as d:
            st=PosixStore(Path(d)/"objects");hub=h(":memory:",st)
            try:
                s,j,l=lease(hub,"a");self.assertTrue(finish(hub,s,j,l)["accepted"]);self.assertTrue(finish(hub,s,j,l)["duplicate"])
                self.assertEqual(hub.get("t",j)["result"],[[6]]);self.assertIsNone(hub.get("other",j))
                row=hub.db.execute("SELECT result,result_ref FROM jobs WHERE id=?",(j,)).fetchone();self.assertIsNone(row[0]);r=json.loads(row[1])
                (st.root/r["key"]).write_bytes(b"corrupt")
                with self.assertRaises(StorageUnavailable):hub.get("t",j)
            finally:hub.close()
    def test_storage_failure_does_not_commit_completion(self):
        class Bad(PosixStore):
            def put(self,*a):raise StorageUnavailable("storage down")
        with tempfile.TemporaryDirectory() as d:
            hub=h(":memory:",Bad(d))
            try:
                s,j,l=lease(hub,"a")
                with self.assertRaises(StorageUnavailable):finish(hub,s,j,l)
                self.assertEqual(hub.get("t",j)["status"],"running")
            finally:hub.close()
    def test_s3_adapter_mock(self):
        class Fake:
            def __init__(self):self.objects={}
            def put_object(self,**kw):
                if kw["Key"] in self.objects:raise RuntimeError("precondition")
                self.objects[kw["Key"]]=kw["Body"]
            def get_object(self,**kw):return {"Body":io.BytesIO(self.objects[kw["Key"]])}
        st=S3Store("bucket","prefix",client=Fake());j=str(uuid.uuid4());r=st.put(j,b"[[6]]");self.assertEqual(st.put(j,b"[[6]]"),r);self.assertEqual(st.get(r),b"[[6]]")
class Disaster(unittest.TestCase):
    def test_backup_restore_promote_and_fence(self):
        with tempfile.TemporaryDirectory() as d:
            d=Path(d);store=PosixStore(d/"primary",identity="pool");db=d/"ledger.db";hub=h(str(db),store)
            s,j,l=lease(hub,"done");finish(hub,s,j,l);j2=hub.submit("t","matmul",P,"unknown");b=hub.claim("w",s,"unknown")
            manifest=backup(db,d/"archive",store);self.assertEqual(len(manifest["objects"]),1);self.assertEqual(verify(d/"archive")["id"],manifest["id"])
            hub.close();target=d/"recovered.db";other=PosixStore(d/"dr",identity="pool")
            report=restore(d/"archive",target,other);self.assertTrue(report["promotion_required"]);self.assertEqual(report["restored_jobs_marked_unknown"],1)
            with self.assertRaises(ValueError):h(str(target),other)
            with self.assertRaises(ValueError):promote(target,manifest["id"])
            promote(target,manifest["id"],source_fenced=True);recovered=h(str(target),other)
            try:
                self.assertEqual(recovered.get("t",j)["result"],[[6]]);self.assertEqual(recovered.get("t",j2)["status"],"lost");self.assertEqual(recovered.submit("t","matmul",P,"unknown"),j2)
                with self.assertRaises(BrokerError):finish(recovered,s,j2,b["lease"])
                with self.assertRaises(BrokerError):recovered.register("w",s,"demo-cpu-w")
                fresh=str(uuid.uuid4());recovered.register("w",fresh,"demo-cpu-w")
                self.assertEqual(recovered.heartbeat("w",fresh)["state"],"ready")
            finally:recovered.close()
            with self.assertRaises(FileExistsError):restore(d/"archive",target,other)
    def test_tampered_backup_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            d=Path(d);hub=h(str(d/"source"));s,j,l=lease(hub,"a");finish(hub,s,j,l);hub.close()
            backup(d/"source",d/"bak")
            with open(d/"bak"/"ledger.sqlite","ab") as f:f.write(b"bad")
            with self.assertRaises(ValueError):verify(d/"bak")

class StagedConcurrency(unittest.TestCase):
    def test_slow_object_io_outside_lock_and_fenced_commit(self):
        import threading,concurrent.futures
        started=threading.Event();release=threading.Event()
        class Slow(PosixStore):
            def put(self,*args):
                started.set()
                if not release.wait(3):raise RuntimeError("test no release")
                return super().put(*args)
        with tempfile.TemporaryDirectory() as d:
            clock=[1000];st=Slow(d)
            hub=Hub(":memory:",{"t":Policy(1,20,10**8,1000,("matmul",))},{"w":WorkerPolicy("n","demo-cpu-w","matmul",1000000,1)},blob_store=st,clock=lambda:clock[0],timeout=5)
            try:
                s,j,l=lease(hub,"x")
                with concurrent.futures.ThreadPoolExecutor(1) as ex:
                    f=ex.submit(finish,hub,s,j,l);self.assertTrue(started.wait(2));self.assertEqual(hub.get("t",j)["status"],"running")
                    clock[0]+=6;self.assertEqual(hub.get("t",j)["status"],"lost");release.set()
                    with self.assertRaises(BrokerError):f.result(timeout=2)
                    self.assertIsNone(hub.get("t",j)["result"])
            finally:release.set();hub.close()

if __name__=="__main__":unittest.main()

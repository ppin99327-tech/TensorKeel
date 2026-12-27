"""Versioned offline serving migration, real independent PG17/18 when configured."""
import json,os,secrets,subprocess,sys,tempfile,time,unittest,uuid
from pathlib import Path
from unittest.mock import patch
from serving_plane import Ledger,PlaneError
from pgstore import StorageUnavailable
import serving_gate as sg
import serving_ledger_upgrade as su

def config():return {"router":{"replicas":{"r1":{}}},"managed_replicas":{"r1":{"identity_sha256":"a"*64,"controller_id":"controller"}}}
POL={"max_inflight":32,"daily_tokens":100000,"minute_requests":100,"daily_requests":1000};LIMIT={"max_inflight":32}
def action(ledger,verb):
    cur=sg.status(ledger,"r1");f=cur["fence"]+1
    data={"action_id":"action-"+str(f),"fence":f,"verb":verb,"replica":"r1","identity_sha256":"a"*64,"plan_sha256":"b"*64,"expected_revision":cur["revision"],"controller_id":"controller",
          "evidence":{"observed_at":time.time(),"identity_sha256":"a"*64,"plan_sha256":"b"*64,"kubernetes_ready":True,"private_service":True,"observed_stopped":True}}
    sg.execute(ledger,data,health_verified=True);return data
class Static(unittest.TestCase):
    def test_version_and_managed_scope(self):
        for src,dst in ((16,17),(18,17),(17,19)):
            with self.assertRaises(ValueError):su.ensure_version(src,dst)
        for src,dst in ((17,17),(17,18),(18,18)):su.ensure_version(src,dst)
        c=config();c["router"]["replicas"]["unmanaged"]={}
        with self.assertRaises(ValueError):su.digest_config(c)
    def test_no_external_mutation_without_explicit_offline(self):
        with patch.object(su.dr,"connect") as conn:
            for op in (su.restore,su.promote,su.abort):
                with self.assertRaises(ValueError):op("src","dst","arc",b"x"*32,config())
            with self.assertRaises(ValueError):su.stage("src","arc",b"x"*32,config())
            conn.assert_not_called()

@unittest.skipUnless(os.environ.get("TK_SERVING_TEST_PG17") and os.environ.get("TK_SERVING_TEST_PG18"),"two isolated real PG clusters absent")
class RealMigration(unittest.TestCase):
    def test_real_pg17_to18_and_guarded_abort(self):
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo
        a=os.environ["TK_SERVING_TEST_PG17"];b=os.environ["TK_SERVING_TEST_PG18"];created=[]
        # Test fixture must satisfy exactly the same operator DSN guard as
        # migration CLI; fail before creating databases, without exposing DSNs.
        try:
            ca,cb=su.dr.db_params(a),su.dr.db_params(b)
        except ValueError:
            self.fail("Serving PG17/18 test DSNs require explicit host, port, user, dbname, sslmode and password/passfile, with no ambient PG* settings; use dedicated loopback test clusters")
        self.assertEqual((ca["host"],cb["host"]),("127.0.0.1","127.0.0.1"),"dedicated loopback fixtures required")
        self.assertEqual((ca["dbname"],cb["dbname"]),("postgres","postgres"),"test administration database required")
        self.assertNotEqual(ca["port"],cb["port"],"independent fixture ports required")
        with psycopg.connect(a) as check17:self.assertEqual(check17.info.server_version//10000,17,"actual PG17 fixture required")
        with psycopg.connect(b) as check18:self.assertEqual(check18.info.server_version//10000,18,"actual PG18 fixture required")
        def new(admin,label):
            name="tk_serv_"+label+"_"+uuid.uuid4().hex[:10]
            with psycopg.connect(admin,autocommit=True) as c:c.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
            created.append((admin,name));return make_conninfo(admin,dbname=name)
        src=new(a,"source");dst=new(b,"target");old_target=new(b,"abort");extra_target=new(b,"extra");failed_target=new(b,"failed")
        cls=[]
        try:
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);key=root/"key";key.write_bytes(secrets.token_bytes(32));key.chmod(0o600);cfg=root/"cfg";cfg.write_text(json.dumps(config()))
                arc=root/"snapshot";arc2=root/"snapshot2";failed_arc=root/"failed-snapshot"
                def cli(op,target,archive=arc,ok=True):
                    env={**os.environ,"TK_SERVING_SOURCE_DSN":src,"TK_SERVING_TARGET_DSN":target}
                    r=subprocess.run([sys.executable,"serving_ledger_upgrade.py",op,"--archive",str(archive),"--key-file",str(key),"--config",str(cfg),"--confirm-offline"],env=env,capture_output=True,text=True,timeout=60)
                    if ok:
                        if r.returncode:raise RuntimeError(r.stderr)
                        return json.loads(r.stdout)
                    self.assertNotEqual(r.returncode,0)
                l=Ledger(config(),pg_dsn=src);cls.append(l)
                activation=action(l,"activate")
                cli("stage",dst,ok=False) # active gate no migration
                jid,_=l.reserve("tenant","model","chat","done",100,POL,LIMIT);l.bind(jid,"r1",8);l.settle(jid,{"input_tokens":3,"output_tokens":4},{"wall_s":0.1})
                unknown,_=l.reserve("tenant","model","chat","unknown",100,POL,LIMIT);l.bind(unknown,"r1",8);l.uncertain(unknown)
                action(l,"deny");cli("stage",dst,ok=False) # uncertain not silently dropped
                l.reconcile(unknown,"operator",True,"engine stopped fixture");action(l,"stop")
                issued=l.issue_key("tenant","full","kept",1,"operator");rev=l.issue_key("tenant","read","revoked",1,"operator");l.revoke_key(rev["id"],"operator")
                l.save_plan("plan",1,{"fixture":True},"operator",0)
                with l.tx():
                    l.db.execute("INSERT INTO gf_serving_locality_hint VALUES(?,?,?,?,?,?)",("a"*64,"tenant","r1",0,1,time.time()))
                self.assertTrue(cli("stage",failed_target,failed_arc)["source_guarded"])
                # Real target schema+guard committed, then injected failure
                # before any restored row commit. It cannot start or overwrite.
                with patch.object(su,"expected_target",side_effect=ValueError("fixture restore failure")):
                    with self.assertRaises(ValueError):su.restore(src,failed_target,failed_arc,key.read_bytes(),config(),True)
                self.assertRaises(StorageUnavailable,Ledger,config(),failed_target)
                cli("restore",failed_target,failed_arc,ok=False)
                self.assertTrue(cli("abort",failed_target,failed_arc)["aborted"])
                self.assertRaises(StorageUnavailable,Ledger,config(),failed_target)
                self.assertTrue(l.ready())
                self.assertTrue(cli("stage",old_target)["source_guarded"])
                self.assertFalse(l.ready());self.assertRaises(StorageUnavailable,l.reserve,"tenant","model","chat","blocked",100,POL,LIMIT)
                self.assertRaises(StorageUnavailable,Ledger,config(),src)
                self.assertTrue(cli("verify",old_target)["verified"])
                self.assertTrue(cli("restore",old_target)["target_guarded"])
                self.assertRaises(StorageUnavailable,Ledger,config(),old_target)
                self.assertTrue(cli("abort",old_target)["aborted"]);self.assertTrue(l.ready())
                self.assertRaises(StorageUnavailable,Ledger,config(),old_target)
                self.assertTrue(cli("stage",dst,arc2)["source_guarded"])
                self.assertTrue(cli("restore",dst,arc2)["target_guarded"])
                self.assertTrue(cli("restore",extra_target,arc2)["target_guarded"])
                self.assertRaises(StorageUnavailable,Ledger,config(),dst)
                self.assertTrue(cli("promote",dst,arc2)["promoted"])
                cli("promote",extra_target,arc2,ok=False);cli("abort",dst,arc2,ok=False)
                self.assertFalse(l.ready());self.assertRaises(StorageUnavailable,Ledger,config(),src)
                m=Ledger(config(),pg_dsn=dst);cls.append(m)
                self.assertEqual(sg.status(m,"r1")["state"],"inactive")
                self.assertEqual(sg.status(m,"r1")["fence"],3)
                # Historical gate receipt is preserved, but replay cannot reopen actual gate.
                sg.execute(m,activation,health_verified=True);self.assertEqual(sg.status(m,"r1")["state"],"inactive")
                self.assertIsNotNone(m.authenticate_key(issued["secret"]));self.assertIsNone(m.authenticate_key(rev["secret"]))
                with self.assertRaises(PlaneError):m.reserve("tenant","model","chat","done",100,POL,LIMIT)
                with m.tx():
                    self.assertEqual(m.db.execute("SELECT state,charged FROM gf_serving_receipts WHERE id=?",(jid,)).fetchone()[0],"succeeded")
                    self.assertEqual(m.db.execute("SELECT state,charged FROM gf_serving_receipts WHERE id=?",(unknown,)).fetchone()[0],"reconciled")
                    self.assertEqual(m.db.execute("SELECT charged FROM gf_serving_receipts WHERE id=?",(unknown,)).fetchone()[0],100)
                    self.assertEqual(m.db.execute("SELECT COUNT(*) FROM gf_serving_locality_hint").fetchone()[0],0)
                    self.assertEqual(m.db.execute("SELECT generation FROM gf_serving_plans WHERE id='plan'").fetchone()[0],1)
                wrong=config();wrong["x"]="different";self.assertRaises(ValueError,Ledger,wrong,dst)
                action(m,"activate");new,_=m.reserve("tenant","model","chat","fresh",100,POL,LIMIT);m.bind(new,"r1",8);m.settle(new,{"input_tokens":1,"output_tokens":2},{"wall_s":0.1})
        finally:
            for l in cls:l.close()
            for admin,name in reversed(created):
                with psycopg.connect(admin,autocommit=True) as c:c.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))

if __name__=="__main__":unittest.main()

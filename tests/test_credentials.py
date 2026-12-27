import unittest,tempfile,os,json,hashlib,threading,http.client
from pathlib import Path
from credentials import TokenFile
from gateway import auth_config,create_server
from hub import Hub,Policy,WorkerPolicy
from unittest.mock import patch

def atomic(path,data,mode=0o600):
    temp=path.with_suffix(".next")
    with open(temp,"wb") as f:f.write(json.dumps(data).encode())
    os.chmod(temp,mode);os.replace(temp,path)
def digest(token):return hashlib.sha256(token.encode()).digest()
class Rotate(unittest.TestCase):
    def test_atomic_revoke_and_recover(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"credentials.json";a="old-credential-fixture";b="new-credential-fixture";bindings={"T":("tenant","t")}
            atomic(p,{"T":a});keys=TokenFile(p,bindings)
            self.assertEqual(keys.get(digest(a)),("tenant","t"))
            atomic(p,{"T":b})
            self.assertIsNone(keys.get(digest(a)));self.assertEqual(keys.get(digest(b)),("tenant","t"))
            atomic(p,{"unknown":a})
            self.assertFalse(keys.ready());self.assertIsNone(keys.get(digest(b)))
            atomic(p,{"T":b},0o644);self.assertFalse(keys.ready())
            atomic(p,{"T":a});self.assertTrue(keys.ready())
            p.unlink();self.assertIsNone(keys.get(digest(a)))
    def test_live_two_hubs_and_readiness_without_restart(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"credentials.json";a="old-admin-fixture-token";b="new-admin-fixture-token"
            atomic(p,{"ADMIN":a});bindings={"ADMIN":("admin","admin")};servers=[]
            try:
                for i in range(2):
                    h=Hub(":memory:",{"t":Policy(1,10,1000000,1000,("matmul",))},{"w":WorkerPolicy("n","demo-cpu-w","matmul",1000000,1)})
                    s=create_server(h,TokenFile(p,bindings),"127.0.0.1",0);t=threading.Thread(target=s.serve_forever,daemon=True);t.start();servers.append((h,s,t))
                def code(s,path,token=None):
                    c=http.client.HTTPConnection("127.0.0.1",s.server_port,timeout=3)
                    try:
                        c.request("GET",path,headers={"Authorization":"Bearer "+token} if token else {})
                        r=c.getresponse();r.read();return r.status
                    finally:c.close()
                for _,s,_ in servers:self.assertEqual(code(s,"/admin/identity",a),200)
                atomic(p,{"ADMIN":b})
                for _,s,_ in servers:
                    self.assertEqual(code(s,"/admin/identity",a),401);self.assertEqual(code(s,"/admin/identity",b),200)
                atomic(p,{})
                for _,s,_ in servers:
                    self.assertEqual(code(s,"/readyz"),503);self.assertEqual(code(s,"/admin/identity",b),401)
                atomic(p,{"ADMIN":b})
                for _,s,_ in servers:self.assertEqual(code(s,"/readyz"),200)
            finally:
                for h,s,t in servers:s.shutdown();s.server_close();t.join();h.close()
    def test_real_config_no_environment_fallback(self):
        cfg=json.loads(Path("cluster.example.json").read_text())
        names={cfg["admin_token_env"]}|{v["token_env"] for v in cfg["tenants"].values()}|{v["token_env"] for v in cfg["workers"].values()}
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"credentials.json";data={n:"sample-fixture-value-"+n for n in names};atomic(p,data)
            t,w,keys,_=auth_config(cfg,p)
            self.assertEqual(keys.get(digest(data["ADMIN_TOKEN"])),("admin","admin"))
            atomic(p,{n:"all-same-fixture-token" for n in names});self.assertFalse(keys.ready())
            with patch.dict(os.environ,data):
                with self.assertRaises(ValueError):auth_config(cfg,p)
    def test_changed_snapshot_during_read_revokes_cached_credentials(self):
        import types
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"credentials.json";a="old-tenant-fixture-token";b="new-tenant-fixture-token"
            atomic(p,{"T":a});keys=TokenFile(p,{"T":("tenant","t")})
            self.assertEqual(keys.get(digest(a)),("tenant","t"))
            atomic(p,{"T":b})
            actual=os.fstat
            calls=0
            def changed(fd):
                nonlocal calls
                info=actual(fd);calls+=1
                if calls%2==0:
                    return types.SimpleNamespace(st_dev=info.st_dev,st_ino=info.st_ino,st_mtime_ns=info.st_mtime_ns+1,st_ctime_ns=info.st_ctime_ns,st_size=info.st_size)
                return info
            with patch("credentials.os.fstat",side_effect=changed):
                self.assertIsNone(keys.get(digest(b)))
                self.assertIsNone(keys.get(digest(a)))
                self.assertFalse(keys.ready())
            self.assertIsNone(keys.get(digest(a)))
            self.assertEqual(keys.get(digest(b)),("tenant","t"))

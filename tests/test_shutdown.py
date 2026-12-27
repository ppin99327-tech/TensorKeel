import contextlib
import hashlib,http.client,json,os,secrets,signal,socket,sqlite3,subprocess,sys,tempfile,threading,time,unittest,urllib.request,urllib.error,uuid
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from broker import BrokerError
from gateway import create_server
from hub import Hub
from worker import Client
from test_api_contract import PROFILES,WORKERS,ROLES,TOKENS,P

def eventually(check,seconds=8):
    stop=time.monotonic()+seconds
    while time.monotonic()<stop:
        if check():return
        time.sleep(.03)
    raise AssertionError("condition timeout")

def call(port,path,role=None,body=None,idem="test",timeout=4):
    headers={}
    if role:headers["Authorization"]="Bearer "+TOKENS[role]
    if body is not None:headers.update({"Content-Type":"application/json","Idempotency-Key":idem})
    c=http.client.HTTPConnection("127.0.0.1",port,timeout=timeout)
    try:
        c.request("POST" if body is not None else "GET",path,headers=headers,body=json.dumps(body).encode() if body is not None else None)
        r=c.getresponse();return r.status,json.loads(r.read())
    finally:c.close()

def start_server(h):
    s=create_server(h,{hashlib.sha256(TOKENS[k].encode()).digest():v for k,v in ROLES.items()},"127.0.0.1",0)
    t=threading.Thread(target=s.serve_forever,kwargs={"poll_interval":.05},daemon=True);t.start()
    return s,t
def stop_server(s,t):
    s.shutdown();s.server_close();t.join();assert s.wait_idle(8)

class Departure(unittest.TestCase):
    def test_depart_refuses_active_and_quarantined_and_is_idempotent(self):
        h=Hub(":memory:",PROFILES,WORKERS)
        try:
            old=str(uuid.uuid4());new=str(uuid.uuid4())
            h.register("w",old,"demo-cpu-w");j=h.submit("a","matmul",P["payload"],"a");b=h.claim("w",old,"p")
            with self.assertRaises(BrokerError):h.depart("w",old)
            outcome=[{"id":j,"status":"succeeded","result":[[6]]}]
            h.finish("w",old,b["lease"],outcome,0)
            self.assertEqual(h.depart("w",old),{"departed":True,"duplicate":False})
            h.register("w",new,"demo-cpu-w")
            self.assertEqual(h.depart("w",old),{"departed":True,"duplicate":True})
            self.assertEqual(h.heartbeat("w",new)["state"],"ready")
            with self.assertRaises(BrokerError):h.heartbeat("w",old)
            with self.assertRaises(BrokerError):h.register("w",old,"demo-cpu-w")
            self.assertTrue(h.finish("w",old,b["lease"],outcome,0)["duplicate"])
            h.db.execute("UPDATE peers SET state='quarantined' WHERE id='w'")
            with self.assertRaises(BrokerError):h.depart("w",new)
            self.assertEqual(h.db.execute("SELECT state FROM peers WHERE id='w'").fetchone()[0],"quarantined")
        finally:h.close()
    def test_durable_departure_across_replicas_and_restart(self):
        with tempfile.TemporaryDirectory() as d:
            db=str(Path(d)/"db");a=Hub(db,PROFILES,WORKERS,shared_sqlite_test=True);b=Hub(db,PROFILES,WORKERS,shared_sqlite_test=True)
            old,new=str(uuid.uuid4()),str(uuid.uuid4())
            try:
                a.register("w",old,"demo-cpu-w");b.depart("w",old);a.register("w",new,"demo-cpu-w");b.depart("w",new)
                with self.assertRaises(BrokerError):a.register("w",old,"demo-cpu-w")
            finally:a.close();b.close()
            c=Hub(db,PROFILES,WORKERS)
            try:
                with self.assertRaises(BrokerError):c.register("w",old,"demo-cpu-w")
                self.assertTrue(c.depart("w",new)["duplicate"])
                c.register("w",str(uuid.uuid4()),"demo-cpu-w")
            finally:c.close()

class Drain(unittest.TestCase):
    def test_draining_hub_completes_admitted_request_before_close(self):
        with tempfile.TemporaryDirectory() as d:
            db=str(Path(d)/"db");a=Hub(db,PROFILES,WORKERS,shared_sqlite_test=True);b=Hub(db,PROFILES,WORKERS,shared_sqlite_test=True)
            s,t=start_server(a);other,thread=start_server(b);entered=threading.Event();release=threading.Event();orig=a.submit
            def slow(*args):
                entered.set();assert release.wait(5);return orig(*args)
            a.submit=slow
            try:
                with ThreadPoolExecutor(1) as pool:
                    f=pool.submit(call,s.server_port,"/v1/jobs","a",P,"admitted")
                    self.assertTrue(entered.wait(2));s.begin_drain()
                    self.assertEqual(call(s.server_port,"/readyz"),(503,{"ready":False}))
                    self.assertEqual(call(s.server_port,"/healthz")[0],200)
                    self.assertEqual(call(s.server_port,"/v1/jobs","a",P,"rejected")[0],503)
                    s.shutdown();s.server_close();t.join()
                    self.assertFalse(s.wait_idle(.05));release.set()
                    status,v=f.result(timeout=4);self.assertEqual(status,202);self.assertTrue(s.wait_idle(2))
                    a.close();a=None
                    self.assertEqual(call(other.server_port,"/v1/jobs","a",P,"admitted"),(202,v))
                    self.assertEqual(b.db.execute("SELECT count(*) FROM jobs").fetchone()[0],1)
            finally:
                release.set()
                if t.is_alive():stop_server(s,t)
                stop_server(other,thread)
                if a:a.close()
                b.close()
    def test_actual_gateway_sigterm_reject_then_persists_admitted_request(self):
        self.gateway_exit(True)
    def test_actual_gateway_deadline_abandons_uncommitted_request(self):
        self.gateway_exit(False)
    def gateway_exit(self,release_before_deadline):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);cfg=json.loads(Path("cluster.example.json").read_text());config=d/"config.json";config.write_text(json.dumps(cfg))
            env={**os.environ,**{v:secrets.token_hex(24) for v in ["ADMIN_TOKEN","RESEARCH_TOKEN","INFERENCE_TOKEN","WORKER_A_TOKEN","WORKER_B_TOKEN"]}}
            with socket.socket() as sock:sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
            script="""
import sys,time
from pathlib import Path
import gateway
orig=gateway.Hub.submit
entered,release=Path(sys.argv[1]),Path(sys.argv[2])
def wrapped(self,*args):
    entered.touch()
    deadline=time.monotonic()+8
    while not release.exists():
        if time.monotonic()>deadline:raise RuntimeError('test timeout')
        time.sleep(.02)
    return orig(self,*args)
gateway.Hub.submit=wrapped
sys.argv=[sys.argv[0],*sys.argv[3:]]
gateway.main()
"""
            proc=subprocess.Popen([sys.executable,"-c",script,str(d/"entered"),str(d/"release"),"--config",str(config),"--db",str(d/"db"),"--port",str(port),"--drain-seconds","1","--shutdown-grace-seconds","4" if release_before_deadline else "1"],env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            def req(path,body=None,idem="first"):
                hd={"Authorization":"Bearer "+env["RESEARCH_TOKEN"],"Idempotency-Key":idem,"Content-Type":"application/json"}
                rq=urllib.request.Request(f"http://127.0.0.1:{port}"+path,headers=hd,data=json.dumps(body).encode() if body else None)
                try:
                    with urllib.request.urlopen(rq,timeout=3) as r:return r.status,json.load(r)
                except urllib.error.HTTPError as e:return e.code,json.load(e)
            def ready():
                try:return req("/readyz")[0]==200
                except OSError:return False
            try:
                eventually(ready)
                with ThreadPoolExecutor(1) as pool:
                    f=pool.submit(req,"/v1/jobs",P)
                    eventually(lambda:(d/"entered").exists());proc.terminate()
                    eventually(lambda:req("/readyz")[0]==503,seconds=.8)
                    self.assertEqual(req("/v1/jobs",P,"after-signal")[0],503)
                    if release_before_deadline:
                        (d/"release").touch()
                        status,v=f.result(timeout=4);self.assertEqual(status,202)
                        out,err=proc.communicate(timeout=8);self.assertEqual(proc.returncode,0,(out,err));self.assertIn(b"database closed after handlers",out)
                        expected=[(v["id"],)]
                    else:
                        out,err=proc.communicate(timeout=8);self.assertEqual(proc.returncode,2,(out,err));self.assertIn(b"pending receipts may be ambiguous",err)
                        self.assertNotIn(b"database closed after handlers",out)
                        with self.assertRaises(OSError):f.result(timeout=4)
                        expected=[]
                    with contextlib.closing(sqlite3.connect(d/"db")) as db, db:
                        self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0],"ok")
                        self.assertEqual(db.execute("SELECT id FROM jobs").fetchall(),expected)
            finally:
                (d/"release").touch()
                if proc.poll() is None:proc.kill();proc.wait()
                proc.stdout.close();proc.stderr.close()
    def test_actual_worker_sigterm_finishes_one_batch_and_departs(self):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);h=Hub(":memory:",PROFILES,WORKERS);s,t=start_server(h)
            j=h.submit("a","matmul",P["payload"],"one")
            script="""
import sys,time,signal
from pathlib import Path
from worker import Worker,Client
from broker import CPUBackend
class Slow(CPUBackend):
    def batch(self,p):
        Path(sys.argv[3]).touch()
        limit=time.monotonic()+12
        while not Path(sys.argv[4]).exists():
            if time.monotonic()>=limit:raise RuntimeError('test timeout')
            time.sleep(.02)
        return super().batch(p)
w=Worker(Client(sys.argv[1],sys.argv[2]),Slow(),'demo-cpu-w')
signal.signal(signal.SIGTERM,w.request_stop)
w.loop()
"""
            proc=subprocess.Popen([sys.executable,"-c",script,f"http://127.0.0.1:{s.server_port}",TOKENS["worker"],str(d/"entered"),str(d/"release")],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            try:
                eventually(lambda:(d/"entered").exists());proc.terminate()
                j2=h.submit("a","matmul",P["payload"],"two")
                # Worker still owns active batch; allow it to complete after SIGTERM.
                self.assertEqual(h.get("a",j)["status"],"running")
                def seen():
                    with h.lock:return h.db.execute("SELECT seen FROM peers WHERE id='w'").fetchone()[0]
                before=seen();eventually(lambda:seen()>before,seconds=5)
                self.assertEqual(h.get("a",j)["status"],"running");(d/"release").touch()
                out,err=proc.communicate(timeout=10);self.assertEqual(proc.returncode,0,(out,err))
                self.assertEqual(h.get("a",j)["result"],[[6]])
                self.assertEqual(h.get("a",j2)["status"],"queued")
                row=h.db.execute("SELECT state,session,active FROM peers WHERE id='w'").fetchone();self.assertEqual(tuple(row),("offline",None,None))
                self.assertEqual(h.db.execute("SELECT count(*) FROM worker_departures").fetchone()[0],1)
                h.register("w",str(uuid.uuid4()),"demo-cpu-w")
            finally:
                (d/"release").touch()
                if proc.poll() is None:proc.kill();proc.wait()
                proc.stdout.close();proc.stderr.close();stop_server(s,t);h.close()
    def test_generated_grace_period_and_supervisor_order(self):
        from deploy.pool import make_pool
        from supervise_vllm import stop_pair
        from unittest.mock import patch
        cfg=json.loads(Path("cluster.example.json").read_text())
        deps=[x for x in make_pool("test","fixture",cfg,"secret")["items"] if x["kind"]=="Deployment"]
        self.assertEqual({x["metadata"]["name"]:x["spec"]["template"]["spec"]["terminationGracePeriodSeconds"] for x in deps},{"gf-hub":45,"gf-worker-a":430,"gf-worker-b":430})
        class Child:
            def poll(self):return None
        e,w=Child(),Child()
        with patch("supervise_vllm.stop_child",return_value=True) as stopped:
            stop_pair(e,w,True,390)
            self.assertEqual([c.args for c in stopped.call_args_list],[(w,390),(e,10)])

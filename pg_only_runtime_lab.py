"""Disposable PG-only runtime proof. Requires explicitly isolated test DSN.
No live cluster, GPU, credentials or production database are accepted implicitly."""
import argparse,hashlib,importlib.util,json,os,secrets,socket,subprocess,sys,tempfile,time,urllib.request,uuid
from pathlib import Path
from psycopg import connect,sql
from psycopg.conninfo import make_conninfo
from sqlite_security import SQLITE_ENABLED
ROOT=Path(__file__).resolve().parent
def run(require_absent=False):
    assert not SQLITE_ENABLED, "must enable explicit PG-only mode"
    if require_absent:
        assert importlib.util.find_spec("sqlite3") is None
        assert importlib.util.find_spec("_sqlite3") is None
    dsn=os.environ.get("GPU_FABRIC_TEST_PG_DSN")
    if not dsn:raise ValueError("disposable isolated test DSN required")
    schema="gf_pgonly_"+uuid.uuid4().hex
    conf=json.loads((ROOT/"cluster.example.json").read_text())
    names={conf["admin_token_env"]}|{t["token_env"] for t in conf["tenants"].values()}|{w["token_env"] for w in conf["workers"].values()}
    env={**os.environ,**{n:secrets.token_hex(32) for n in names},"GF_LAB_PG":make_conninfo(dsn,options=f"-c search_path={schema}")}
    with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
    base=f"http://127.0.0.1:{port}";workers=[];hub=None;checks=[]
    def request(path,token=None,body=None,idem=None):
        h={}
        if token:h["Authorization"]="Bearer "+env[token]
        if body is not None:h["Content-Type"]="application/json"
        if idem:h["Idempotency-Key"]=idem
        with urllib.request.urlopen(urllib.request.Request(base+path,data=json.dumps(body).encode() if body is not None else None,headers=h),timeout=3) as r:return json.load(r)
    def stop(p):
        if p is None:return
        if p.poll() is None:p.terminate()
        try:p.wait(20)
        except subprocess.TimeoutExpired:p.kill();p.wait()
    def wait_ready(p):
        for _ in range(80):
            try:request("/readyz");return
            except OSError:
                if p.poll() is not None:raise RuntimeError("Hub exited")
                time.sleep(.2)
        raise RuntimeError("Hub not ready")
    with connect(dsn,autocommit=True,connect_timeout=5) as c:c.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        with tempfile.TemporaryDirectory() as tmp,open(Path(tmp)/"runtime.log","w+") as log:
            local=Path(tmp)/"forbidden.db"
            def start(args):return subprocess.Popen([sys.executable,*args],cwd=ROOT,env=env,stdout=log,stderr=log)
            def start_hub():return start(["gateway.py","--config","cluster.example.json","--db",str(local),"--postgres-env","GF_LAB_PG","--port",str(port)])
            try:
                negative=subprocess.run([sys.executable,"gateway.py","--config","cluster.example.json","--db",str(local),"--port",str(port)],cwd=ROOT,env=env,capture_output=True,text=True,timeout=5)
                assert negative.returncode!=0 and "PostgreSQL-only runtime requires explicit PostgreSQL DSN" in negative.stderr
                assert not local.exists() and not Path(str(local)+".lock").exists()
                checks.append("sqlite_fallback_refused_before_state_creation")
                hub=start_hub();wait_ready(hub)
                for w in conf["workers"].values():workers.append(start(["worker.py","--hub",base,"--backend","cpu","--demo-id",w["physical_id"],"--token-env",w["token_env"]]))
                for _ in range(80):
                    peers=request("/admin/summary",conf["admin_token_env"])["workers"]
                    if len(peers)==2 and all(p["state"]=="ready" for p in peers):break
                    time.sleep(.2)
                else:raise RuntimeError("workers not ready")
                checks.append("two_actual_workers_ready")
                body={"profile":"matmul","payload":{"op":"matmul","a":[[1,2],[3,4]],"b":[[5,6],[7,8]]}}
                tokens=[t["token_env"] for t in conf["tenants"].values()]
                def submit(i,tag):
                    token=tokens[i];j=request("/v1/jobs",token,body,tag)["id"]
                    assert request("/v1/jobs",token,body,tag)["id"]==j
                    for _ in range(100):
                        r=request("/v1/jobs/"+j,token)
                        if r["status"]=="succeeded":
                            assert r["result"]==[[19,22],[43,50]];return j
                        assert r["status"] in ("queued","running"),r["status"]
                        time.sleep(.2)
                    raise RuntimeError("job timed out")
                ids=[submit(i,"pg-only-"+str(i)) for i in range(2)]
                checks.append("two_tenants_exact_results_and_idempotency")
                stop(hub);hub=None
                hub=start_hub();wait_ready(hub)
                for i,j in enumerate(ids):
                    assert request("/v1/jobs",tokens[i],body,"pg-only-"+str(i))["id"]==j
                    assert request("/v1/jobs/"+j,tokens[i])["result"]==[[19,22],[43,50]]
                checks.append("real_hub_restart_preserved_both_receipts")
                assert submit(0,"after-restart") not in ids
                checks.append("new_work_after_restart_succeeded")
                assert not local.exists() and not Path(str(local)+".lock").exists()
                checks.append("no_local_sqlite_files_created")
            finally:
                for w in workers:stop(w)
                stop(hub)
    finally:
        with connect(dsn,autocommit=True,connect_timeout=5) as c:c.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
    return {"scope":"real PostgreSQL + CPU HTTP and two Worker processes; no physical GPU","sqlite_modules_absent_required":require_absent,"checks":checks,"passed":len(checks)}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--confirm-disposable-pg",action="store_true",required=True);p.add_argument("--require-absent-sqlite",action="store_true")
    a=p.parse_args();print(json.dumps(run(a.require_absent_sqlite),indent=2))

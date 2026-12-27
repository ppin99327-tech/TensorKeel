"""Isolated, actual two-process PostgreSQL synchronous streaming failover lab.

Uses only new temporary loopback-only PostgreSQL clusters under the operator's
selected temp directory; no production DSN, no external storage, no real GPU.
After manual promotion the single remaining primary is explicitly degraded.
"""
import argparse,json,os,secrets,socket,subprocess,tempfile,time,uuid
from pathlib import Path
from hub import Hub,Policy,WorkerPolicy
from broker import CPUBackend
from pgstore import StorageUnavailable

def free_port():
    with socket.socket() as s:s.bind(("127.0.0.1",0));return s.getsockname()[1]
def run(bin_dir,work_dir=None):
    import psycopg
    from psycopg.conninfo import make_conninfo
    bin_dir=Path(bin_dir).resolve()
    for name in ("initdb","pg_ctl","pg_basebackup","postgres"):
        if not (bin_dir/name).is_file():raise ValueError("PostgreSQL binary missing: "+name)
    with tempfile.TemporaryDirectory(prefix="gf-pg-failover-",dir=work_dir) as d:
        root=Path(d);os.chmod(root,0o700);primary=root/"primary";standby=root/"standby"
        pw=secrets.token_urlsafe(32);password=root/"password";password.write_text(pw+"\n");os.chmod(password,0o600)
        user=__import__("getpass").getuser();p1=free_port();p2=free_port()
        while p2==p1:p2=free_port()
        hubs=[];live=[]
        def cmd(name,*args,env=None,timeout=60):
            p=subprocess.run([str(bin_dir/name),*map(str,args)],env=env,capture_output=True,text=True,timeout=timeout)
            if p.returncode:raise RuntimeError(name+" failed; inspect isolated lab log")
            return p.stdout
        def start(data,port):
            cmd("pg_ctl","-D",data,"-l",root/(data.name+".log"),"-o",f"-c listen_addresses=127.0.0.1 -c unix_socket_directories='' -p {port} -c wal_level=replica","-w","start")
            live.append(data)
        def stop(data,mode):
            cmd("pg_ctl","-D",data,"-m",mode,"-w","stop")
            live.remove(data)
        connect=lambda port:make_conninfo(host="127.0.0.1",port=port,dbname="postgres",user=user,password=pw,connect_timeout=5)
        def wait(check,timeout=20):
            limit=time.monotonic()+timeout
            while time.monotonic()<limit:
                if check():return
                time.sleep(.1)
            raise RuntimeError("replication validation timed out")
        try:
            cmd("initdb","--no-locale","-E","UTF8","--auth=scram-sha-256","--pwfile",password,"-D",primary)
            start(primary,p1)
            # Use the isolated primary's own superuser only for replication setup.
            env={**os.environ,"PGPASSWORD":pw,"PGAPPNAME":"gf_standby"}
            cmd("pg_basebackup","-h","127.0.0.1","-p",p1,"-U",user,"-D",standby,"-R","-X","stream","-c","fast",env=env,timeout=90)
            # Persist the temporary secret privately so the standby can authenticate.
            with open(standby/"postgresql.auto.conf","a") as f:
                f.write("\nprimary_conninfo = '"+make_conninfo(host="127.0.0.1",port=p1,user=user,password=pw,application_name="gf_standby").replace("'","''")+"'\n")
            start(standby,p2)
            with psycopg.connect(connect(p1),autocommit=True) as c:
                version=c.execute("SHOW server_version").fetchone()[0]
                c.execute("ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (gf_standby)'")
                c.execute("SELECT pg_reload_conf()")
                wait(lambda:bool(c.execute("SELECT 1 FROM pg_stat_replication WHERE application_name='gf_standby' AND sync_state='sync' AND state='streaming'").fetchone()))
                sync=c.execute("SELECT sync_state,state FROM pg_stat_replication WHERE application_name='gf_standby'").fetchone()
            with psycopg.connect(connect(p2),autocommit=True) as c:assert c.execute("SELECT pg_is_in_recovery()").fetchone()[0]
            target=make_conninfo(host="127.0.0.1,127.0.0.1",port=f"{p1},{p2}",dbname="postgres",user=user,password=pw)
            tenants={"t":Policy(1,20,10**7,1000,("matmul",))}
            workers={"w":WorkerPolicy("n","demo-cpu-w","matmul",10**7,1)}
            hubs=[Hub("",tenants,workers,pg_dsn=target,pg_reuse_seconds=120,timeout=60) for _ in range(3)]
            a,b,c=hubs;session=str(uuid.uuid4());p={"op":"matmul","a":[[2]],"b":[[3]]}
            a.register("w",session,"demo-cpu-w")
            j=a.submit("t","matmul",p,"completed");lease=b.claim("w",session,"p1")
            out=[{"id":j,"status":"succeeded","result":CPUBackend().batch([p])[0]}]
            assert c.finish("w",session,lease["lease"],out,0)["accepted"]
            j2=a.submit("t","matmul",p,"inflight");l2=b.claim("w",session,"p2")
            # Primary loss at a durable job/lease boundary. Stop only this fresh lab cluster.
            begin=time.monotonic();stop(primary,"immediate")
            cmd("pg_ctl","-D",standby,"-w","promote")
            with psycopg.connect(connect(p2),autocommit=True) as con:assert not con.execute("SELECT pg_is_in_recovery()").fetchone()[0]
            failed=0
            def retry(fn):
                nonlocal failed
                for _ in range(4):
                    try:return fn()
                    except StorageUnavailable:failed+=1;time.sleep(.1)
                raise RuntimeError("new read-write primary not reached")
            assert retry(lambda:a.get("t",j))["result"]==[[6]]
            assert retry(lambda:b.submit("t","matmul",p,"completed"))==j
            assert retry(lambda:c.finish("w",session,lease["lease"],out,0))["duplicate"]
            assert retry(lambda:a.claim("w",session,"p2"))==l2
            out2=[{"id":j2,"status":"succeeded","result":CPUBackend().batch([p])[0]}]
            assert retry(lambda:b.finish("w",session,l2["lease"],out2,0))["accepted"]
            assert retry(lambda:c.get("t",j2))["result"]==[[6]]
            with psycopg.connect(connect(p2),autocommit=True) as con:assert con.execute("SELECT count(*) FROM jobs WHERE status='succeeded'").fetchone()[0]==2
            return {"scope":"actual PostgreSQL primary and synchronous streaming standby on ONE cloud computer; operator-controlled immediate primary stop and standby promotion; single primary degraded after failover; not CNPG or physical fault-domain HA","postgres_version":version,"initial_standby_sync_state":sync[0],"initial_standby_state":sync[1],"primary_stopped_before_promotion":True,"confirmed_completed_job_preserved":True,"inflight_lease_preserved_and_completed":True,"duplicate_submission_and_completion_verified":True,"successful_jobs":2,"hub_replicas":3,"stale_connection_failures_retried":failed,"local_failover_and_job_verification_seconds":round(time.monotonic()-begin,3)}
        finally:
            for h in hubs:
                try:h.close()
                except Exception:pass
            for data in live[:]:
                try:stop(data,"fast")
                except Exception:pass

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--pg-bin",required=True);p.add_argument("--work-dir");p.add_argument("--confirm-local-disposable",action="store_true");a=p.parse_args()
    if not a.confirm_local_disposable:p.error("explicit permission for disposable local clusters required")
    print(json.dumps(run(a.pg_bin,a.work_dir),indent=2))

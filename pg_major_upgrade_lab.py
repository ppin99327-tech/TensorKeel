"""Real PG17 to PG18 data-only migration acceptance, isolated loopback clusters only."""
import argparse,contextlib,json,os,secrets,subprocess,sys,tempfile,time,uuid
from pathlib import Path
from unittest.mock import patch
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError
from storage import PosixStore
import pg_disaster as dr

def run(src_admin,tgt_admin,bin_dir):
    a=dr.db_params(src_admin);b=dr.db_params(tgt_admin)
    if a["host"]!=b["host"] or a["host"]!="127.0.0.1" or a["port"]==b["port"] or a["dbname"]!=b["dbname"] or a["dbname"]!="postgres":raise ValueError("two separately initialized loopback disposable clusters required")
    with psycopg.connect(src_admin) as c:assert c.info.server_version//10000==17
    with psycopg.connect(tgt_admin) as c:assert c.info.server_version//10000==18
    suffix=uuid.uuid4().hex[:10];created=[];checks=[];start=time.monotonic()
    def new(admin,kind):
        name="tk_migrate_"+kind+"_"+suffix;role=name+"_owner";pw=secrets.token_hex(32)
        with psycopg.connect(admin,autocommit=True) as c:
            c.execute(sql.SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD {}").format(sql.Identifier(role),sql.Literal(pw)))
            created.append((admin,name,role))
            c.execute(sql.SQL("CREATE DATABASE {} OWNER {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name),sql.Identifier(role)))
        return name,make_conninfo(admin,dbname=name,user=role,password=pw)
    def refuse(fn):
        try:fn()
        except (ValueError,BrokerError):return
        raise AssertionError("unsafe migration operation accepted")
    def h(dsn,store):
        return Hub("",{"tenant":Policy(1,100,10**8,100000,("matmul",))},{"worker":WorkerPolicy("node","demo-cpu-worker","matmul",10**7,1)},pg_dsn=dsn,blob_store=store)
    def finish(hub,key,value,session):
        payload={"op":"matmul","a":[[value]],"b":[[3]]}
        j=hub.submit("tenant","matmul",payload,key);r=hub.claim("worker",session,key)
        assert r["jobs"][0]["id"]==j
        hub.finish("worker",session,r["lease"],[{"id":j,"status":"succeeded","result":[[value*3]]}],0.1)
        assert hub.get("tenant",j)["result"]==[[value*3]];return j,payload
    def guard(dsn):
        with psycopg.connect(dsn) as c:return dr.meta(c).get("dr_guard")
    try:
        src_name,src=new(src_admin,"source");good_name,good=new(tgt_admin,"good");bad_name,bad=new(tgt_admin,"bad");ab_name,ab=new(tgt_admin,"abort")
        with tempfile.TemporaryDirectory(prefix="tk-major-upgrade-") as td:
            root=Path(td);key=root/"backup-key";key.write_bytes(secrets.token_bytes(32));key.chmod(0o600);arc=root/"archive"
            def config(name):
                loc=root/name;loc.mkdir();cfg=root/(name+".json");c={"kind":"posix","root":str(loc),"identity":"upgrade-fixture"};cfg.write_text(json.dumps({"result_storage":c}));return cfg,PosixStore(loc,"upgrade-fixture")
            src_cfg,src_store=config("source");good_cfg,good_store=config("target");bad_cfg,bad_store=config("failed");ab_cfg,ab_store=config("aborted")
            def cli(action,dsn,cfg=None,extra=(),ok=True):
                env={**os.environ,"GPU_FABRIC_DR_DSN":dsn};cmd=[sys.executable,"pg_disaster.py",action,"--archive",str(arc),"--key-file",str(key),"--pg-bin-dir",str(bin_dir)]
                if cfg:cmd+=["--config",str(cfg)]
                proc=subprocess.run([*cmd,*extra],env=env,text=True,capture_output=True,timeout=60)
                if ok:
                    if proc.returncode:raise RuntimeError(f"{action} failed: {proc.stderr}")
                    return json.loads(proc.stdout)
                assert proc.returncode!=0;return proc.stderr
            old=str(uuid.uuid4())
            hub=h(src,src_store)
            try:
                hub.register("worker",old,"demo-cpu-worker");j1,p1=finish(hub,"first",7,old);j2,p2=finish(hub,"second",11,old)
            finally:hub.close()
            m=cli("backup",src,src_cfg);assert m["pg_major"]==17 and m["table_counts"]["jobs"]==2 and len(m["objects"])==2
            assert cli("verify",src)["id"]==m["id"];checks.append("real_source_backup_authenticated")
            cli("restore",good,good_cfg,ok=False);checks.append("implicit_cross_major_denied")
            # A tool failure after target guard creation must not produce a usable target.
            original=dr.call_tool
            def failed(t,command,args,d=None,timeout=900):
                if command=="pg_restore" and "--data-only" in args:raise ValueError("injected isolated restore tool failure")
                return original(t,command,args,d,timeout)
            with patch.object(dr,"call_tool",side_effect=failed):
                refuse(lambda:dr.restore(arc,bad,key.read_bytes(),bin_dir,bad_store,target_major=18))
            assert guard(bad)=="restoring:"+m["id"];refuse(lambda:h(bad,bad_store))
            cli("abort",bad,bad_cfg,("--target-major","18","--confirm-target-stopped"))
            assert guard(bad)=="aborted:"+m["id"];checks.append("failed_restore_guard_and_permanent_abort")
            staged=cli("restore",ab,ab_cfg,("--target-major","18"));assert staged["target_pg_major"]==18
            refuse(lambda:h(ab,ab_store));cli("abort",ab,ab_cfg,("--target-major","18"),ok=False)
            cli("abort",ab,ab_cfg,("--target-major","18","--confirm-target-stopped"))
            assert guard(ab)=="aborted:"+m["id"];refuse(lambda:h(ab,ab_store))
            hub=h(src,src_store)
            try:assert hub.get("tenant",j1)["result"]==[[21]] and hub.submit("tenant","matmul",p1,"first")==j1
            finally:hub.close()
            checks.append("prepromotion_abort_source_receipts_preserved")
            result=cli("restore",good,good_cfg,("--target-major","18"));assert result["restored_jobs_marked_unknown"]==0
            refuse(lambda:h(good,good_store));checks.append("real_pg18_target_guarded_before_cutover")
            # Actual lab-only source write fencing: deny new connections then
            # terminate any matching source DB backend; operator still attests worker stop.
            with psycopg.connect(src_admin,autocommit=True) as c:
                c.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(sql.Identifier(src_name)))
                c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=%s",(src_name,))
            try:
                with psycopg.connect(src):raise AssertionError("source still connects")
            except psycopg.OperationalError:pass
            ev={"backup_id":m["id"],"restore_id":result["restore_id"],"source_database":src_name,"target_database":good_name,"operator":"isolated-fixture","reference":"local source database connections denied, old Hub stopped; target role distinct","isolated_at":time.time(),"api_stopped":True,"workers_stopped":True,"db_write_fenced":True,"credentials_rotated":True}
            ep=root/"evidence.json";ep.write_text(json.dumps(ev));cli("promote",good,good_cfg,("--fencing-evidence",str(ep)),ok=False)
            cli("promote",good,good_cfg,("--target-major","18","--fencing-evidence",str(ep)))
            assert guard(good) is None;hub=h(good,good_store)
            try:
                assert hub.get("tenant",j1)["result"]==[[21]] and hub.get("tenant",j2)["result"]==[[33]]
                assert hub.submit("tenant","matmul",p1,"first")==j1 and hub.submit("tenant","matmul",p2,"second")==j2
                refuse(lambda:hub.register("worker",old,"demo-cpu-worker"));fresh=str(uuid.uuid4());hub.register("worker",fresh,"demo-cpu-worker");j3,_=finish(hub,"after",13,fresh)
                assert j3 not in (j1,j2)
            finally:hub.close()
            cli("abort",good,good_cfg,("--target-major","18","--confirm-target-stopped"),ok=False)
            checks += ["source_db_connections_actually_fenced","real_pg17_to_18_promoted","old_sessions_rejected_and_two_object_results_idempotent","new_pg18_job_acknowledged","postpromotion_blind_rollback_refused"]
            return {"scope":"real independent loopback PG17 and PG18 clusters on one host, signed data-only schema-v1 ledger, real separate POSIX result storage and CPU receipts; no physical DR/real GPU/unknown schema migration","checks":checks,"passed":True,"source_major":17,"target_major":18,"elapsed_s":round(time.monotonic()-start,3)}
    finally:
        for admin,name,role in reversed(created):
            with psycopg.connect(admin,autocommit=True) as c:
                c.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))
                c.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--pg17-bin-dir",required=True);p.add_argument("--confirm-disposable-loopback-clusters",action="store_true",required=True);p.add_argument("--output",type=Path)
    a=p.parse_args();r=run(os.environ["GF_PG17_ADMIN_DSN"],os.environ["GF_PG18_ADMIN_DSN"],a.pg17_bin_dir)
    if a.output:a.output.write_text(json.dumps(r,indent=2)+"\n")
    print(json.dumps(r,indent=2))
if __name__=="__main__":main()

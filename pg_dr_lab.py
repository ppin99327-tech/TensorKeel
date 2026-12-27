"""Real two-disposable-PostgreSQL-cluster and TLS S3Proxy logical DR acceptance."""
import argparse,contextlib,hashlib,json,os,secrets,shutil,socket,subprocess,sys,tempfile,time,uuid
from pathlib import Path
from unittest.mock import patch
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError,CPUBackend
from storage import S3Store
from pgstore import StorageUnavailable
import pg_disaster as dr
from s3_lab import fixture_env

@contextlib.contextmanager
def s3_fixture(jar,root):
    jar=Path(jar).resolve()
    with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
    endpoint=f"https://127.0.0.1:{port}"
    access=secrets.token_hex(12);secret=secrets.token_urlsafe(32);pw=secrets.token_hex(16)
    ks=root/"keystore.jks";cert=root/"ca.pem";data=root/"s3-data";data.mkdir()
    def keytool(args):
        r=subprocess.run(["keytool",*args],capture_output=True,timeout=30)
        if r.returncode:raise RuntimeError("test certificate tooling failed")
    keytool(["-genkeypair","-alias","gf","-keyalg","RSA","-keysize","2048","-dname","CN=localhost","-ext","SAN=ip:127.0.0.1,dns:localhost","-validity","1","-storetype","JKS","-keystore",str(ks),"-storepass",pw,"-keypass",pw])
    keytool(["-exportcert","-rfc","-alias","gf","-keystore",str(ks),"-storepass",pw,"-file",str(cert)])
    conf=root/"s3proxy.conf"
    conf.write_text("\n".join([f"s3proxy.secure-endpoint={endpoint}","s3proxy.authorization=aws-v2-or-v4",f"s3proxy.identity={access}",f"s3proxy.credential={secret}",f"s3proxy.keystore-path={ks}",f"s3proxy.keystore-password={pw}","jclouds.provider=filesystem",f"jclouds.filesystem.basedir={data}","jclouds.identity=gf","jclouds.credential=gf"])+"\n");os.chmod(conf,0o600)
    env={"AWS_ACCESS_KEY_ID":access,"AWS_SECRET_ACCESS_KEY":secret,"AWS_DEFAULT_REGION":"us-east-1","AWS_EC2_METADATA_DISABLED":"true","AWS_SESSION_TOKEN":None,"AWS_SECURITY_TOKEN":None,"AWS_PROFILE":None,"AWS_DEFAULT_PROFILE":None}
    with fixture_env(env),open(root/"s3proxy.log","w") as log:
        p=subprocess.Popen(["java","-Xmx512m","-jar",str(jar),"--properties",str(conf)],stdout=log,stderr=log,cwd=root)
        try:
            a=S3Store("gf-dr-source","results",endpoint,region="us-east-1",logical_identity="gf-real-dr-lab",ca_file=str(cert))
            b=S3Store("gf-dr-target","results",endpoint,region="us-east-1",logical_identity="gf-real-dr-lab",ca_file=str(cert))
            for _ in range(100):
                if p.poll() is not None:raise RuntimeError("local S3 fixture exited")
                try:a.c.list_buckets();break
                except Exception:time.sleep(.2)
            else:raise RuntimeError("local S3 fixture not ready")
            a.c.create_bucket(Bucket=a.bucket);b.c.create_bucket(Bucket=b.bucket);yield a,b
        finally:
            p.terminate()
            try:p.wait(8)
            except subprocess.TimeoutExpired:p.kill();p.wait()
def expect(label,fn,errors=(ValueError,StorageUnavailable)):
    try:fn()
    except errors:return label
    raise AssertionError(label+" was not refused")
def make_hub(dsn,st):
    t={"a":Policy(1,100,10000000,10000,("matmul",),wait_seconds=300)}
    w={"a":WorkerPolicy("n1","demo-cpu-a","matmul",10000000,1),"b":WorkerPolicy("n2","demo-cpu-b","matmul",10000000,1)}
    return Hub("",t,w,pg_dsn=dsn,blob_store=st,timeout=120,max_run=600,retry_pure_matmul=1)
def task(x):
    return {"op":"matmul","a":[[x]],"b":[[3]]}
def completed(h,key,x,s):
    jid=h.submit("a","matmul",task(x),key);b=h.claim("a",s,key)
    assert [j["id"] for j in b["jobs"]]==[jid]
    out=[{"id":jid,"status":"succeeded","result":CPUBackend().batch([task(x)])[0]}]
    h.finish("a",s,b["lease"],out,.1);assert h.get("a",jid)["result"]==[[3*x]]
    return jid
def guard(dsn):
    with psycopg.connect(dsn,autocommit=True) as c:return dr.meta(c).get("dr_guard")
def run(src_admin,tgt_admin,bin_dir,jar,workspace):
    a=dr.db_params(src_admin);b=dr.db_params(tgt_admin)
    assert a["host"]==b["host"]=="127.0.0.1" and a["port"]!=b["port"] and a["dbname"]==b["dbname"]=="postgres","two separate loopback test clusters required"
    sid=uuid.uuid4().hex[:10];names={"src":"gf_source_"+sid,"target":"gf_target_"+sid,"bad":"gf_bad_"+sid,"busy":"gf_busy_"+sid}
    made=[];roles=[];started=time.monotonic()
    def create(admin,n):
        role=n+"_owner";pw=secrets.token_hex(32)
        with psycopg.connect(admin,autocommit=True) as c:
            c.execute(sql.SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD {}").format(sql.Identifier(role),sql.Literal(pw)))
            roles.append((admin,role))
            c.execute(sql.SQL("CREATE DATABASE {} OWNER {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(n),sql.Identifier(role)))
        made.append((admin,n))
        dsn=make_conninfo(admin,dbname=n,user=role,password=pw)
        with psycopg.connect(dsn) as c:
            assert c.execute("SELECT rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls FROM pg_roles WHERE rolname=current_user").fetchone()==(False,False,False,False,False)
        return dsn
    try:
        src=create(src_admin,names["src"]);target=create(tgt_admin,names["target"]);bad=create(tgt_admin,names["bad"]);busy=create(tgt_admin,names["busy"])
        with tempfile.TemporaryDirectory(prefix="gf-dr-lab-",dir=workspace) as d:
            root=Path(d);os.chmod(root,0o700)
            with s3_fixture(jar,root) as (store,recovery):
                key=secrets.token_bytes(32);arc=root/"archive";h=make_hub(src,store);checks=["non_superuser_dedicated_database_owner_roles_verified"]
                try:
                    old=str(uuid.uuid4());oldb=str(uuid.uuid4())
                    h.register("a",old,"demo-cpu-a");h.register("b",oldb,"demo-cpu-b")
                    j1=completed(h,"done-7",7,old);j2=completed(h,"done-11",11,old)
                    # Synthetic pre-existing quarantine; don't erase it in recovery.
                    with h.tx():h.db.execute("UPDATE peers SET state='quarantined' WHERE id='b'")
                    running=h.submit("a","matmul",task(17),"inflight")
                    lease=h.claim("a",old,"old-active")
                    assert [j["id"] for j in lease["jobs"]]==[running] and h.get("a",running)["status"]=="running"
                    queued=h.submit("a","matmul",task(19),"queued");assert h.get("a",queued)["status"]=="queued"
                    original=dr.call_tool;post=[]
                    # Real concurrent commit after exported snapshot, before real pg_dump.
                    def concurrent(t,cmd,args,d=None,timeout=900):
                        if cmd=="pg_dump" and not post:post.append(h.submit("a","matmul",task(23),"after-snapshot"))
                        return original(t,cmd,args,d,timeout)
                    with patch.object(dr,"call_tool",side_effect=concurrent):m=dr.backup(src,arc,key,bin_dir,store)
                    assert len(post)==1 and h.get("a",post[0])["status"]=="queued"
                    assert m["table_counts"]["jobs"]==4 and len(m["objects"])==2
                    assert dr.verify(arc,key,bin_dir)["id"]==m["id"]
                    checks.append("consistent_snapshot_actual_concurrent_commit_excluded")
                    # Signed source backup rejects unexpected dedicated-database schema.
                    with psycopg.connect(src,autocommit=True) as admin:admin.execute("CREATE VIEW public.unexpected_view AS SELECT id FROM public.jobs")
                    try:checks.append(expect("unexpected_source_schema_rejected",lambda:dr.backup(src,root/"extra-schema",key,bin_dir,store)))
                    finally:
                        with psycopg.connect(src,autocommit=True) as admin:admin.execute("DROP VIEW public.unexpected_view")
                    with patch.object(store,"get",side_effect=StorageUnavailable("test storage failure")):
                        checks.append(expect("incomplete_object_backup_rejected",lambda:dr.backup(src,root/"partial",key,bin_dir,store)))
                    assert not (root/"partial"/"manifest.json").exists()
                    checks.append(expect("wrong_hmac_key_rejected",lambda:dr.verify(arc,secrets.token_bytes(32),bin_dir)))
                    signed=root/"signed-tamper";shutil.copytree(arc,signed)
                    e=json.loads((signed/"manifest.json").read_text());e["manifest"]["table_counts"]["jobs"]+=1;(signed/"manifest.json").write_bytes(dr.canonical(e))
                    checks.append(expect("modified_manifest_rejected",lambda:dr.verify(signed,key,bin_dir)))
                    corrupt=root/"corrupt-obj";shutil.copytree(arc,corrupt)
                    obj=next(iter(m["objects"].values()));(corrupt/"objects"/obj["key"]).write_bytes(b"bad")
                    checks.append(expect("corrupt_archive_object_rejected",lambda:dr.verify(corrupt,key,bin_dir)))
                    checks.append(expect("same_source_target_rejected",lambda:dr.restore(arc,src,key,bin_dir,store)))
                    checks.append(expect("recovery_cannot_reuse_source_storage_location",lambda:dr.restore(arc,target,key,bin_dir,store)))
                    with psycopg.connect(busy,autocommit=True) as c:c.execute("CREATE TABLE public.protected_value(v integer)");c.execute("INSERT INTO public.protected_value VALUES(42)")
                    checks.append(expect("nonempty_target_rejected",lambda:dr.restore(arc,busy,key,bin_dir,recovery)))
                    with psycopg.connect(busy) as c:assert c.execute("SELECT v FROM public.protected_value").fetchone()==(42,)
                    wrong=S3Store(recovery.bucket,recovery.prefix,client=recovery.c,logical_identity="wrong")
                    checks.append(expect("wrong_storage_identity_rejected",lambda:dr.restore(arc,target,key,bin_dir,wrong)))
                    # Authenticated-but-truncated fixture: list/TOC still readable,
                    # pg_restore must reject actual data load and roll back ALL rows.
                    tr=root/"truncated";shutil.copytree(arc,tr)
                    raw=(arc/dr.DUMP).read_bytes()
                    for cut in (len(raw)*3//4,len(raw)*4//5,len(raw)*9//10,len(raw)-100):
                        (tr/dr.DUMP).write_bytes(raw[:cut])
                        tm=dict(m,dump_bytes=cut,dump_sha256=hashlib.sha256(raw[:cut]).hexdigest())
                        (tr/"manifest.json").write_bytes(dr.canonical({"manifest":tm,"hmac_sha256":dr.mac(key,tm)}))
                        try:dr.verify(tr,key,bin_dir);break
                        except ValueError:continue
                    else:raise AssertionError("could not create truncated data fixture with valid TOC")
                    checks.append(expect("pg_restore_truncated_data_rejected",lambda:dr.restore(tr,bad,key,bin_dir,recovery)))
                    with psycopg.connect(bad) as c:
                        rr=dr.counts(c);assert rr["hub_meta"]==1 and sum(rr.values())==1,rr
                    assert guard(bad)=="restoring:"+m["id"]
                    checks.append(expect("failed_restore_runtime_start_rejected",lambda:make_hub(bad,recovery)))
                    # Normal recovery. Original source remains live at this point.
                    restored=dr.restore(arc,target,key,bin_dir,recovery)
                    assert restored["restored_jobs_marked_unknown"]==2 and guard(target)=="pending:"+m["id"]
                    checks.append(expect("pending_target_runtime_start_rejected",lambda:make_hub(target,recovery)))
                    checks.append(expect("source_not_fenced_promotion_rejected",lambda:dr.promote(arc,target,key,bin_dir,{},recovery)))
                    assert h.get("a",j1)["result"]==[[21]] and h.get("a",j2)["result"]==[[33]]
                    assert h.get("a",running)["status"]=="running" and h.get("a",queued)["status"]=="queued"
                finally:h.close()
                # Actual DBA fencing on disposable source cluster, distinct reset
                # target credentials, and no running API/worker service in this lab.
                with psycopg.connect(src_admin,autocommit=True) as c:
                    c.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(sql.Identifier(names["src"])))
                    c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=%s",(names["src"],))
                checks.append(expect("source_database_connections_actually_blocked",lambda:psycopg.connect(src,connect_timeout=3),errors=(psycopg.OperationalError,)))
                ev={"backup_id":m["id"],"restore_id":restored["restore_id"],"source_database":names["src"],"target_database":names["target"],"operator":"synthetic lab","reference":"source test DB ALLOW_CONNECTIONS false; no API worker processes; target separate cluster and password","isolated_at":time.time(),"api_stopped":True,"workers_stopped":True,"db_write_fenced":True,"credentials_rotated":True}
                checks.append(expect("mismatched_evidence_rejected",lambda:dr.promote(arc,target,key,bin_dir,dict(ev,target_database=names["busy"]),recovery)))
                checks.append(expect("wrong_restore_instance_rejected",lambda:dr.promote(arc,target,key,bin_dir,dict(ev,restore_id=str(uuid.uuid4())),recovery)))
                alternate=S3Store("gf-alternate","results",client=recovery.c,logical_identity="gf-real-dr-lab")
                alternate.c.create_bucket(Bucket=alternate.bucket)
                for r in m["objects"].values():alternate.put(r["key"].split("/")[1],recovery.get(r))
                checks.append(expect("different_recovery_storage_mapping_rejected",lambda:dr.promote(arc,target,key,bin_dir,ev,alternate)))
                checks.append(expect("incomplete_restore_not_promotable",lambda:dr.promote(arc,bad,key,bin_dir,dict(ev,target_database=names["bad"]),recovery)))
                # Disrupt target object only; promotion rechecks actual TLS S3 bytes.
                original_object=store.get(obj)
                recovery.c.put_object(Bucket=recovery.bucket,Key=recovery.object_key(obj),Body=b"damaged")
                checks.append(expect("damaged_target_object_blocks_promotion",lambda:dr.promote(arc,target,key,bin_dir,ev,recovery)))
                assert guard(target)=="pending:"+m["id"]
                recovery.c.put_object(Bucket=recovery.bucket,Key=recovery.object_key(obj),Body=original_object)
                p=dr.promote(arc,target,key,bin_dir,ev,recovery);assert p["promoted"] and guard(target) is None
                checks.append("actual_source_fence_and_explicit_promotion")
                c=make_hub(target,recovery)
                try:
                    for j,x,idem in [(j1,7,"done-7"),(j2,11,"done-11")]:
                        assert c.get("a",j)["result"]==[[3*x]] and c.submit("a","matmul",task(x),idem)==j
                    for j,x,idem in [(running,17,"inflight"),(queued,19,"queued")]:
                        r=c.get("a",j);assert r["status"]=="lost" and r["lost_attempts"]==1 and c.submit("a","matmul",task(x),idem)==j
                    assert c.get("a",post[0]) is None # committed after recovery point, reconcile externally
                    assert any(w["id"]=="b" and w["state"]=="quarantined" for w in c.summary()["workers"])
                    checks.append(expect("old_worker_register_rejected",lambda:c.register("a",old,"demo-cpu-a"),errors=(BrokerError,)))
                    checks.append(expect("old_worker_heartbeat_rejected",lambda:c.heartbeat("a",old),errors=(BrokerError,)))
                    checks.append(expect("old_active_lease_completion_rejected",lambda:c.finish("a",old,lease["lease"],[{"id":running,"status":"succeeded","result":[[51]]}],.1),errors=(BrokerError,)))
                    fresh=str(uuid.uuid4());c.register("a",fresh,"demo-cpu-a");new=completed(c,"after-promotion",31,fresh)
                    assert c.get("a",new)["result"]==[[93]]
                    usage=c.usage("a")["today"]
                    assert sum(r["n"] for r in usage)==5 and sum(r["n"] for r in usage if r["status"]=="succeeded")==3
                    checks.extend(["two_completed_results_retrieved_from_recovery_s3","four_snapshot_idempotency_keys_preserved",
                                   "queued_and_running_marked_lost_no_replay","post_snapshot_job_not_restored_rpo_boundary",
                                   "quarantine_preserved","new_worker_new_job_completed","exact_ledger_five_jobs_three_success"])
                finally:c.close()
                # Invoke actual operator entrypoint: promoted DB must remain
                # independently backup-able, not just a one-shot recovered state.
                again=root/"after-promotion-archive";keypath=root/"hmac.key";dr.write_new(keypath,key)
                config=root/"recovery-config.json";config.write_text(json.dumps({"result_storage":{"kind":"s3","bucket":recovery.bucket,"prefix":recovery.prefix,"endpoint":recovery.c.meta.endpoint_url,"region":"us-east-1","identity":"gf-real-dr-lab","ca_file":str(root/"ca.pem")}}))
                args=[sys.executable,str(Path(dr.__file__).resolve()),"backup","--archive",str(again),"--key-file",str(keypath),"--pg-bin-dir",str(bin_dir),"--config",str(config)]
                env=dict(os.environ,GPU_FABRIC_DR_DSN=target)
                result=subprocess.run(args,env=env,capture_output=True,text=True,timeout=90)
                if result.returncode:raise AssertionError("operator CLI backup failed")
                assert json.loads(result.stdout)["table_counts"]["jobs"]==5
                args=[sys.executable,str(Path(dr.__file__).resolve()),"verify","--archive",str(again),"--key-file",str(keypath),"--pg-bin-dir",str(bin_dir)]
                result=subprocess.run(args,capture_output=True,text=True,timeout=90)
                assert result.returncode==0 and len(json.loads(result.stdout)["objects"])==3
                checks.append("promoted_database_rebackup_and_cli_verify")
                return {"scope":"two isolated actual PostgreSQL clusters on one VM; real TLS S3Proxy filesystem two buckets; no GPU or production PITR",
                        "postgres_major":m["pg_major"],"tables":len(m["table_counts"]),"source_snapshot_jobs":m["table_counts"]["jobs"],
                        "source_result_objects":len(m["objects"]),"restored_unknown_jobs":restored["restored_jobs_marked_unknown"],
                        "restore_elapsed_s":restored["restore_elapsed_s"],"total_elapsed_s":round(time.monotonic()-started,3),
                        "checks":checks,"passed":len(checks)}
    finally:
        for admin,n in reversed(made):
            with psycopg.connect(admin,autocommit=True) as c:
                c.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(n)))
        for admin,n in reversed(roles):
            with psycopg.connect(admin,autocommit=True) as c:c.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(n)))
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--confirm-disposable-lab",action="store_true")
    p.add_argument("--pg-bin-dir",required=True);p.add_argument("--s3proxy-jar",required=True);p.add_argument("--work-dir",required=True);p.add_argument("--output",required=True)
    a=p.parse_args()
    if not a.confirm_disposable_lab:p.error("explicit isolated test confirmation required")
    r=run(os.environ["GF_DR_TEST_SOURCE_ADMIN"],os.environ["GF_DR_TEST_TARGET_ADMIN"],a.pg_bin_dir,a.s3proxy_jar,a.work_dir)
    Path(a.output).write_text(json.dumps(r,indent=2)+"\n")
    print(json.dumps(r,indent=2))
if __name__=="__main__":main()

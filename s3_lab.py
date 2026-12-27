"""Real local HTTPS S3Proxy filesystem-backed integration with synthetic objects.

Explicitly uses an approved standalone test jar, not included in GPU Fabric.
No data outside the lab temporary root; no external S3 or production credentials.
"""
import argparse,contextlib,hashlib,json,os,secrets,socket,subprocess,tempfile,time,uuid
from pathlib import Path
from hub import Hub,Policy,WorkerPolicy
from broker import CPUBackend
from pgstore import StorageUnavailable
from storage import S3Store,ref_for
from disaster import backup,verify,restore,promote
from s3_provider_probe import probe

@contextlib.contextmanager
def fixture_env(values):
    previous={k:os.environ.get(k) for k in values}
    try:
        for k,v in values.items():
            if v is None:os.environ.pop(k,None)
            else:os.environ[k]=v
        yield
    finally:
        for k,v in previous.items():
            if v is None:os.environ.pop(k,None)
            else:os.environ[k]=v

def run(jar,work_dir=None,pg_dsn=None):
    from botocore.exceptions import ClientError
    jar=Path(jar).resolve()
    if not jar.is_file():raise ValueError("approved S3Proxy jar required")
    with tempfile.TemporaryDirectory(prefix="gf-s3-lab-",dir=work_dir) as d:
        root=Path(d);os.chmod(root,0o700);data=root/"objects";data.mkdir(mode=0o700)
        with socket.socket() as sock:sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
        endpoint=f"https://127.0.0.1:{port}";key=secrets.token_hex(12);secret=secrets.token_urlsafe(32);ksp=secrets.token_hex(16);cert=root/"ca.pem";keystore=root/"keystore.jks"
        def run_cmd(args):
            r=subprocess.run(args,capture_output=True,text=True,timeout=30)
            if r.returncode:raise RuntimeError("TLS fixture generation failed")
        run_cmd(["keytool","-genkeypair","-alias","gf","-keyalg","RSA","-keysize","2048","-dname","CN=localhost","-ext","SAN=ip:127.0.0.1,dns:localhost","-validity","1","-storetype","JKS","-keystore",str(keystore),"-storepass",ksp,"-keypass",ksp])
        run_cmd(["keytool","-exportcert","-rfc","-alias","gf","-keystore",str(keystore),"-storepass",ksp,"-file",str(cert)])
        config=root/"s3proxy.conf"
        config.write_text("\n".join([f"s3proxy.secure-endpoint={endpoint}","s3proxy.authorization=aws-v2-or-v4",f"s3proxy.identity={key}",f"s3proxy.credential={secret}",f"s3proxy.keystore-path={keystore}",f"s3proxy.keystore-password={ksp}","jclouds.provider=filesystem",f"jclouds.filesystem.basedir={data}","jclouds.identity=gf","jclouds.credential=gf"])+"\n");os.chmod(config,0o600)
        proc=None;log=None;hubs=[]
        def open_server(st):
            nonlocal proc,log
            log=open(root/"s3proxy.log","a+")
            proc=subprocess.Popen(["java","-Xmx512m","-jar",str(jar),"--properties",str(config)],stdout=log,stderr=log,cwd=root)
            deadline=time.monotonic()+20
            while time.monotonic()<deadline:
                if proc.poll() is not None:
                    log.seek(0);raise RuntimeError("S3Proxy startup failed: "+log.read()[-1500:].replace(secret,"[redacted]").replace(key,"[redacted]").replace(ksp,"[redacted]"))
                try:st.c.list_buckets();return
                except Exception:time.sleep(.2)
            raise RuntimeError("S3 service not ready")
        def close_server():
            nonlocal proc,log
            if proc is not None:
                if proc.poll() is None:proc.terminate()
                try:proc.wait(8)
                except subprocess.TimeoutExpired:proc.kill();proc.wait()
                proc=None
            if log is not None:log.close();log=None
        env={"AWS_ACCESS_KEY_ID":key,"AWS_SECRET_ACCESS_KEY":secret,"AWS_DEFAULT_REGION":"us-east-1","AWS_EC2_METADATA_DISABLED":"true","AWS_SESSION_TOKEN":None,"AWS_SECURITY_TOKEN":None,"AWS_PROFILE":None,"AWS_DEFAULT_PROFILE":None}
        with fixture_env(env):
            store=S3Store("gf-primary","results-domain",endpoint,region="us-east-1",logical_identity="gf-lab-pool",ca_file=str(cert))
            dr=S3Store("gf-recovery","results-domain",endpoint,region="us-east-1",logical_identity="gf-lab-pool",ca_file=str(cert))
            try:
                open_server(store)
                for s in (store,dr):s.c.create_bucket(Bucket=s.bucket)
                capability=probe(store)
                # Explicitly reject a forged checksum at the provider, where supported.
                bad_checksum_refused=False
                try:store.c.put_object(Bucket=store.bucket,Key="badchecksum/"+uuid.uuid4().hex,Body=b"fixture",ChecksumSHA256="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",IfNoneMatch="*")
                except ClientError as e:bad_checksum_refused=e.response["ResponseMetadata"]["HTTPStatusCode"] in (400,422)
                # The adapter must reject the local private certificate without its CA.
                tls_refused=False
                no_ca=S3Store(store.bucket,store.prefix,endpoint,region="us-east-1")
                try:no_ca.c.list_buckets()
                except Exception as e:tls_refused=type(e).__name__=="SSLError"
                assert tls_refused,"untrusted certificate was not rejected"
                with fixture_env({"AWS_ACCESS_KEY_ID":"invalid-fixture","AWS_SECRET_ACCESS_KEY":"invalid-fixture-secret"}):
                    wrong=S3Store(store.bucket,store.prefix,endpoint,region="us-east-1",ca_file=str(cert))
                    try:wrong.c.list_buckets()
                    except ClientError as e:assert e.response["ResponseMetadata"]["HTTPStatusCode"] in (401,403)
                    else:raise RuntimeError("invalid credentials accepted")
                t={"t":Policy(1,20,10**7,1000,("matmul",))}
                w={"w":WorkerPolicy("n","demo-cpu-w","matmul",10**7,1)}
                db=root/"ledger";a=Hub(str(db),t,w,blob_store=store,shared_sqlite_test=True,timeout=120);b=Hub(str(db),t,w,blob_store=store,shared_sqlite_test=True,timeout=120);hubs=[a,b]
                p={"op":"matmul","a":[[2]],"b":[[3]]};session=str(uuid.uuid4())
                a.register("w",session,"demo-cpu-w");j=a.submit("t","matmul",p,"first");lease=b.claim("w",session,"poll")
                out=[{"id":j,"status":"succeeded","result":CPUBackend().batch([p])[0]}]
                assert a.finish("w",session,lease["lease"],out,0)["accepted"]
                assert b.finish("w",session,lease["lease"],out,0)["duplicate"]
                assert b.get("t",j)["result"]==[[6]]
                j2=a.submit("t","matmul",p,"outage");l2=b.claim("w",session,"poll2")
                out2=[{"id":j2,"status":"succeeded","result":[[6]]}]
                close_server()
                try:b.finish("w",session,l2["lease"],out2,0)
                except StorageUnavailable:pass
                else:raise RuntimeError("failed object write committed task")
                assert a.get("t",j2)["status"]=="running"
                open_server(store)
                assert b.finish("w",session,l2["lease"],out2,0)["accepted"]
                assert a.get("t",j)["result"]==[[6]] and a.get("t",j2)["result"]==[[6]]
                m=backup(db,root/"archive",store);assert len(m["objects"])==2 and verify(root/"archive")["id"]==m["id"]
                a.close();b.close();hubs=[]
                target=root/"recovered";r=restore(root/"archive",target,dr);assert r["promotion_required"]
                try:Hub(str(target),t,w,blob_store=dr,timeout=120)
                except ValueError:pass
                else:raise RuntimeError("unguarded restored ledger")
                promote(target,m["id"],source_fenced=True)
                c=Hub(str(target),t,w,blob_store=dr,timeout=120);hubs=[c]
                assert c.get("t",j)["result"]==[[6]] and c.get("t",j2)["result"]==[[6]]
                # Corruption of a referenced DR blob by a privileged lab writer must be detected.
                with c.tx():row=c.db.execute("SELECT result_ref FROM jobs WHERE id=?",(j,)).fetchone()
                ref=json.loads(row[0]);dr.c.put_object(Bucket=dr.bucket,Key=dr.object_key(ref),Body=b"corrupt")
                try:c.get("t",j)
                except StorageUnavailable:pass
                else:raise RuntimeError("corrupt result returned")
                result={"scope":"real single-process S3Proxy HTTPS filesystem backend; synthetic CPU result objects; no AWS/S3 cluster or multi-endpoint guarantees","s3_tls_verified":True,"untrusted_tls_rejected":tls_refused,"wrong_credentials_rejected":True,"bad_checksums_rejected_by_provider":bad_checksum_refused,"conditional_create_probe":capability,"duplicate_finish_verified":True,"service_outage_no_false_completion":True,"service_restart_same_lease_completion":True,"two_objects_backed_up_and_verified":True,"guarded_restore_to_second_bucket":True,"corrupt_result_rejected":True}
                if pg_dsn:
                    import sys
                    sys.path.insert(0,str(Path(__file__).resolve().parent/"tests"))
                    from test_pg_real_extended import isolated
                    from benchmark_sustained import run as scale_run
                    scale=S3Store("gf-scale","isolated-scale",endpoint,region="us-east-1",logical_identity="gf-scale",ca_file=str(cert))
                    scale.c.create_bucket(Bucket=scale.bucket)
                    with isolated(pg_dsn) as target:
                        result["real_pg_and_s3_scale"]=scale_run(4,target,scale)
                    count=sum(len(page.get("Contents",[])) for page in scale.c.get_paginator("list_objects_v2").paginate(Bucket=scale.bucket,Prefix=scale.prefix+"/results/"))
                    assert count==512
                    result["real_pg_and_s3_scale"]["persisted_result_objects"]=count
                return result
            finally:
                for h in hubs:h.close()
                close_server()
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--s3proxy-jar",required=True);p.add_argument("--work-dir");p.add_argument("--confirm-local-disposable",action="store_true");p.add_argument("--real-pg",action="store_true",help="run 128-slot scale with explicitly supplied disposable GPU_FABRIC_TEST_PG_DSN");a=p.parse_args()
    if not a.confirm_local_disposable:p.error("explicit local disposable test confirmation required")
    dsn=os.environ.get("GPU_FABRIC_TEST_PG_DSN") if a.real_pg else None
    if a.real_pg and not dsn:p.error("disposable PostgreSQL DSN required")
    print(json.dumps(run(a.s3proxy_jar,a.work_dir,dsn),indent=2))

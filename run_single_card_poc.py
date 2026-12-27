"""Bounded supervised one-card GPU Fabric 0.33 qualification.
No cluster changes, no external service exposure, no network outside loopback.
CPU rehearsal never claims GPU evidence. Real mode requires approved GPU and PG.
"""
import argparse,contextlib,hashlib,ipaddress,json,os,secrets,socket,subprocess,sys,tempfile,time,uuid
from pathlib import Path
from urllib.error import HTTPError
from gpu_acceptance import HTTP,inventory_gate,compare_completions
from single_gpu_pilot import P,exact_result,reject,wait_job
from telemetry import discover

ROOT=Path(__file__).resolve().parent

def verify_source():
    manifest=json.loads((ROOT/'reviewed-source-sha256.json').read_text())
    if not manifest or any(hashlib.sha256((ROOT/f).read_bytes()).hexdigest()!=sha for f,sha in manifest.items()):
        raise RuntimeError('reviewed 0.33 source hash mismatch')
    return hashlib.sha256((ROOT/'reviewed-source-sha256.json').read_bytes()).hexdigest()

def freeport():
    with socket.socket() as s:
        s.bind(('127.0.0.1',0));return s.getsockname()[1]

@contextlib.contextmanager
def database(args,work):
    """Require a new unique schema in explicitly dedicated loopback PG database."""
    if not args.postgres_env:
        if args.mode=='real-cuda':raise ValueError('real CUDA mode requires actual PostgreSQL')
        yield None, lambda: None
        return
    if not args.confirm_disposable_postgres:raise ValueError('disposable PG permission required')
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict,make_conninfo
    dsn=os.environ.get(args.postgres_env)
    if not dsn:raise ValueError('dedicated PG DSN not set')
    params=conninfo_to_dict(dsn)
    if params.get('host')!='127.0.0.1' or params.get('hostaddr','127.0.0.1')!='127.0.0.1' or not str(params.get('dbname','')).startswith('gf_poc_') or any(x in params for x in ('service','options')):
        raise ValueError('dedicated gf_poc_ database and explicit 127.0.0.1 required; no forwarded PG DSN')
    schema='gf_poc_'+uuid.uuid4().hex
    with psycopg.connect(dsn,autocommit=True,connect_timeout=5) as c:
        assert c.execute('SELECT current_database()').fetchone()[0]==params['dbname']
        c.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
    scoped=make_conninfo(dsn,options='-c search_path='+schema)
    def session():
        with psycopg.connect(scoped,connect_timeout=5) as c:
            return c.execute("SELECT session FROM peers WHERE id='poc-worker'").fetchone()[0]
    try:
        yield scoped,session
    finally:
        with psycopg.connect(dsn,autocommit=True,connect_timeout=5) as c:
            c.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(schema)))

def run(args):
    source_sha=verify_source()
    gpu=args.mode=='real-cuda'
    if gpu:
        if not args.confirm_exclusive_licensed_gpu or not args.expected_uuid:
            raise ValueError('explicit authorization and independently recorded GPU UUID required')
        physical=discover()
        if physical['uuid'].lower()!=args.expected_uuid.lower():raise RuntimeError('visible GPU does not match operator-approved inventory')
        uid=physical['uuid']
        if physical['free_mib']<256 or physical['temperature_c']>85:raise RuntimeError('GPU is not eligible for isolated test')
    else:
        if args.expected_uuid or args.confirm_exclusive_licensed_gpu:raise ValueError('do not supply GPU approval in CPU rehearsal')
        uid='demo-cpu-poc';physical=None
    # Parent process never creates a CUDA context; only the real Worker does.
    port=freeport(); base=f'https://127.0.0.1:{port}';started=time.monotonic();checks=[]
    def ok(name,obs=None):
        checks.append({'name':name,'passed':True,'observation':obs})
    procs=[]
    with tempfile.TemporaryDirectory(prefix='gf-poc-') as tmp:
        p=Path(tmp);os.chmod(p,0o700)
        with database(args,p) as (dsn,pg_session):
            with open(p/'process.log','w+') as log:
                # Self-signed private fixture trust root; not a production CA.
                cert=p/'cert.pem';key=p/'tls.key'
                subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=GF disposable local PoC','-addext','subjectAltName=IP:127.0.0.1','-keyout',str(key),'-out',str(cert)],check=True,capture_output=True,timeout=20)
                conf={'admin_token_env':'GF_POC_ADMIN','metrics_token_env':'GF_POC_METRICS','tenants':{},'workers':{'poc-worker':{'token_env':'GF_POC_WORKER','node':'poc-local-node','physical_id':uid,'profile':'matmul','backend':'cuda' if gpu else 'cpu','batch_bytes':8388608,'batch_size':16}}}
                for name,units in [('tenant-a',1),('tenant-b',32)]:
                    conf['tenants'][name]={'token_env':'GF_POC_'+name[-1].upper(),'weight':1,'max_pending':16,'max_bytes':33554432,'daily_units':units,'profiles':['matmul'],'wait_seconds':90}
                cfg=p/'config.json';cfg.write_text(json.dumps(conf));os.chmod(cfg,0o600)
                # Child environment includes only necessary runtime settings and fresh synthetic auth.
                safe={k:v for k,v in os.environ.items() if k in ('PATH','HOME','LANG','LC_ALL','LD_LIBRARY_PATH','CUDA_HOME','CUDA_PATH','CUDA_VISIBLE_DEVICES','NVIDIA_VISIBLE_DEVICES','VIRTUAL_ENV','SYSTEMROOT','TMPDIR')}
                env={**safe,**{k:secrets.token_hex(32) for k in ('GF_POC_ADMIN','GF_POC_METRICS','GF_POC_WORKER','GF_POC_A','GF_POC_B')},'PYTHONDONTWRITEBYTECODE':'1','PYTHONUNBUFFERED':'1'}
                if dsn:env['GF_POC_SCOPED_DSN']=dsn
                c=HTTP(base,str(cert));admin,a,b,worker,metrics=(env[k] for k in ('GF_POC_ADMIN','GF_POC_A','GF_POC_B','GF_POC_WORKER','GF_POC_METRICS'))
                def start(argv):
                    proc=subprocess.Popen([sys.executable,*argv],cwd=ROOT,env=env,stdout=log,stderr=log)
                    procs.append(proc);return proc
                def stop(proc,hard=False):
                    if proc and proc.poll() is None:
                        proc.kill() if hard else proc.terminate()
                        try:proc.wait(15)
                        except subprocess.TimeoutExpired:proc.kill();proc.wait(10);raise RuntimeError('test process did not shut down gracefully')
                def begin_hub():
                    argv=['gateway.py','--config',str(cfg),'--port',str(port),'--tls-cert',str(cert),'--tls-key',str(key)]
                    argv+=['--postgres-env','GF_POC_SCOPED_DSN','--pg-reuse-seconds','30'] if dsn else ['--db',str(p/'ledger.db')]
                    return start(argv)
                def begin_worker():
                    argv=['worker.py','--hub',base,'--backend','cuda' if gpu else 'cpu','--token-env','GF_POC_WORKER','--ca-file',str(cert)]
                    if not gpu:argv+=['--demo-id',uid]
                    return start(argv)
                def until(pred,seconds,description,required=()):
                    deadline=time.monotonic()+seconds
                    while time.monotonic()<deadline:
                        if any(x.poll() is not None for x in required):raise RuntimeError(description+': child exited')
                        try:
                            if pred():return
                        except OSError:pass
                        time.sleep(.2)
                    raise TimeoutError(description)
                def summary():return c.call('/admin/summary',admin)
                def state():return summary()['workers'][0]['state']
                def ready():
                    s=summary()
                    if gpu:
                        inventory={'nodes':[{'node':'poc-local-node','observed':[physical]}]}
                        return inventory_gate(s,inventory,1)['eligible']
                    return len(s['workers'])==1 and s['workers'][0]['state']=='ready' and s['workers'][0]['backend']=='cpu' and s['workers'][0]['physical_id']==uid
                def session():
                    if dsn:return pg_session()
                    import sqlite3
                    with contextlib.closing(sqlite3.connect('file:'+str(p/'ledger.db')+'?mode=ro',uri=True)) as con:
                        return con.execute("SELECT session FROM peers WHERE id='poc-worker'").fetchone()[0]
                def complete(token,key):
                    payload={'profile':'matmul','payload':P}
                    jid=c.call('/v1/jobs',token,payload,key)['id']
                    wait_job(c,token,jid,time.monotonic()+45)
                    assert c.call('/v1/jobs',token,payload,key)['id']==jid
                    return jid
                def preserved(token,jid,key):
                    r=c.call('/v1/jobs/'+jid,token)
                    assert r['status']=='succeeded' and exact_result(r['result'])
                    assert c.call('/v1/jobs',token,{'profile':'matmul','payload':P},key)['id']==jid
                hub=w=None
                try:
                    hub=begin_hub();until(lambda:c.call('/readyz',admin).get('ready') is True,30,'Hub TLS readiness',(hub,))
                    assert summary()['control_plane']['database']['mode']==('postgres' if dsn else 'sqlite')
                    ok('actual_hub_TLS_and_database_backend','postgres' if dsn else 'sqlite')
                    # Reject a different CA (the system trust store has no fixture CA).
                    try:HTTP(base,None).call('/readyz',admin)
                    except OSError:ok('untrusted_TLS_rejected')
                    else:raise RuntimeError('fixture endpoint unexpectedly trusted by system CA')
                    reject(c,'/admin/summary',a,403);reject(c,'/admin/summary',metrics,403)
                    ok('real_role_boundaries')
                    w=begin_worker();until(ready,90,'registered and admitted Worker',(hub,w))
                    old_session=session();assert old_session
                    ok('real_worker_registered_and_ready','CUDA actual inventory match' if gpu else 'CPU rehearsal only')
                    before=c.call('/admin/worker-completions',admin)
                    ja=complete(a,'first-shared-key');jb=complete(b,'first-shared-key');assert ja!=jb
                    reject(c,'/v1/jobs/'+ja,b,404);reject(c,'/v1/jobs/'+jb,a,404)
                    reject(c,'/v1/jobs',a,400,{'profile':'matmul','payload':P},'quota-excess','tenant quota exceeded')
                    jb2=complete(b,'b-extra')
                    ok('tenant_quota_idempotency_isolation_and_three_results')
                    assert compare_completions(before,c.call('/admin/worker-completions',admin),['poc-worker'],3)['delta_matches_jobs']
                    ok('exact_worker_completion_counts')
                    # Only stop our own idle, just-completed test Worker. No claim
                    # of in-flight or physical GPU fault injection.
                    until(lambda:state()=='ready',10,'Worker idle before process loss',(hub,w))
                    t=time.monotonic();stop(w,hard=True)
                    until(lambda:state()=='offline',30,'Hub declared stopped Worker offline',(hub,))
                    ok('between_jobs_abrupt_worker_loss_observed_offline',round(time.monotonic()-t,3))
                    w=begin_worker();until(ready,90,'worker recovered',(hub,w))
                    assert session()!=old_session
                    reject(c,'/worker/heartbeat',worker,400,{'session':old_session})
                    ok('new_session_and_old_session_rejected')
                    preserved(a,ja,'first-shared-key');preserved(b,jb,'first-shared-key');preserved(b,jb2,'b-extra')
                    jb3=complete(b,'post-worker-loss')
                    ok('preserved_receipts_and_new_job_after_worker_loss')
                    # Coordinated restart of both local processes and same durable DB.
                    stop(w);w=None;until(lambda:state()=='offline',12,'clean departure',(hub,))
                    stop(hub);hub=begin_hub();until(lambda:c.call('/readyz',admin).get('ready') is True,30,'restarted Hub TLS readiness',(hub,))
                    preserved(b,jb3,'post-worker-loss')
                    w=begin_worker();until(ready,90,'worker after coordinated Hub restart',(hub,w))
                    complete(b,'post-hub-restart')
                    ok('coordinated_hub_restart_durable_receipt_and_new_job')
                    delta=compare_completions(before,c.call('/admin/worker-completions',admin),['poc-worker'],5)
                    assert delta['delta_matches_jobs'] and delta['all_workers_completed']
                    ok('five_results_exact_durable_completion_delta',delta['completion_delta'])
                    return {'scope':'REAL_CUDA_WORKER_LOOPBACK_PG_SINGLE_SERVER' if gpu else 'CPU_REHEARSAL_ONLY','not_validated':'in-flight GPU/physical hardware fault, Kubernetes, multi-card, vLLM, production SLO or FTO','source_manifest_sha256':source_sha,'device':{k:v for k,v in physical.items() if k!='uuid'} if physical else None,'device_uuid_sha256':hashlib.sha256(uid.encode()).hexdigest() if gpu else None,'database':'postgres' if dsn else 'sqlite','checks':checks,'passed':len(checks),'elapsed_seconds':round(time.monotonic()-started,3)}
                finally:
                    # No real credentials or raw session values leave the test.
                    for proc in reversed(procs):
                        try:stop(proc)
                        except RuntimeError:pass
                    if any(proc.poll() is None for proc in procs):raise RuntimeError('test process cleanup incomplete')

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode',choices=['cpu-rehearsal','real-cuda'],required=True)
    p.add_argument('--confirm-dedicated-test-environment',action='store_true')
    p.add_argument('--confirm-exclusive-licensed-gpu',action='store_true')
    p.add_argument('--expected-uuid')
    p.add_argument('--postgres-env')
    p.add_argument('--confirm-disposable-postgres',action='store_true')
    a=p.parse_args()
    if not a.confirm_dedicated_test_environment:p.error('explicit dedicated disposable test environment permission required')
    print(json.dumps(run(a),indent=2))

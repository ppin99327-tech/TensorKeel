"""Real offline CPU reference and optional staged binary rollback rehearsal.
No GPU, dependencies, real credentials, network beyond loopback, or persistent ledger.
"""
import argparse,json,os,secrets,signal,socket,subprocess,sys,tempfile,time,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parent

def run(baseline=None, rollout=False, serve=False):
    started=time.monotonic()
    if serve and (rollout or baseline is not None):raise ValueError("interactive CPU lab cannot be combined with rollback")
    if baseline is not None and not rollout:raise ValueError('baseline requires rollout rehearsal')
    prior=Path(baseline).resolve() if baseline else ROOT
    for root in {prior,ROOT}:
        for n in ('gateway.py','worker.py','cluster.example.json'):
            if not (root/n).is_file():raise ValueError('trusted source checkout required')
    conf=json.loads((ROOT/'cluster.example.json').read_text())
    if rollout and json.loads((prior/'cluster.example.json').read_text())!=conf:
        raise ValueError('binary rollback requires identical reviewed CPU configuration')
    if conf.get('simulation_only') or conf.get('enterprise_identity') or conf.get('result_storage') or any(w.get('backend')!='cpu' for w in conf['workers'].values()):raise ValueError('CPU reference configuration required')
    names={conf['admin_token_env']}|{t['token_env'] for t in conf['tenants'].values()}|{w['token_env'] for w in conf['workers'].values()}
    with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
    base=f'http://127.0.0.1:{port}';procs=[];steps=[]
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with tempfile.TemporaryDirectory(prefix='gf-cpu-reference-') as tmp,open(Path(tmp)/'quickstart.log','w+') as log:
        # No inherited proxy, Python path or cloud/database/service credentials.
        env={'PATH':os.environ.get('PATH','/usr/bin:/bin'),'HOME':tmp,'LC_ALL':'C','PYTHONDONTWRITEBYTECODE':'1',**{n:secrets.token_hex(32) for n in names}}
        def request(path,token=None,body=None,idem=None):
            headers={}
            if token:headers['Authorization']='Bearer '+env[token]
            if body is not None:headers['Content-Type']='application/json'
            if idem:headers['Idempotency-Key']=idem
            req=urllib.request.Request(base+path,data=json.dumps(body).encode() if body is not None else None,headers=headers)
            with opener.open(req,timeout=2) as r:return json.load(r)
        def start(args,root):
            p=subprocess.Popen([sys.executable,*args],cwd=root,env=env,stdout=log,stderr=log);procs.append(p)
        def stop():
            # Keep Hub available while workers finish their last poll/receipt.
            for group in (procs[1:],procs[:1]):
                for p in group:
                    if p.poll() is None:p.terminate()
                for p in group:
                    try:p.wait(12)
                    except subprocess.TimeoutExpired:p.kill();p.wait()
            procs.clear()
        def launch(root,label):
            if procs:raise RuntimeError('previous process set still active')
            start(['gateway.py','--config',str(ROOT/'cluster.example.json'),'--db',str(Path(tmp)/'ledger.db'),'--port',str(port),'--drain-seconds','0'],root)
            start_time=time.monotonic()
            while time.monotonic()-start_time<12:
                try:request('/readyz');request('/admin/identity',conf['admin_token_env']);break
                except OSError:
                    if procs[0].poll() is not None:raise RuntimeError('Hub exited before readiness; check Python version, loopback port and temporary-directory permissions')
                    time.sleep(.1)
            else:raise RuntimeError('Hub not ready within 12s; check local loopback access and process startup')
            for w in conf['workers'].values():start(['worker.py','--hub',base,'--backend','cpu','--demo-id',w['physical_id'],'--token-env',w['token_env']],root)
            steps.append({'stage':label,'hub_pid':procs[0].pid,'worker_count':len(procs)-1,'authenticated_readiness':True})
        body={'profile':'matmul','payload':{'op':'matmul','a':[[1,2],[3,4]],'b':[[5,6],[7,8]]}}
        token=conf['tenants']['research']['token_env'];expected=[[19,22],[43,50]]
        def assert_job(jid):
            deadline=time.monotonic()+20
            while time.monotonic()<deadline:
                r=request('/v1/jobs/'+jid,token)
                if r['status']=='succeeded':
                    if r['result']!=expected:raise RuntimeError('wrong result')
                    return
                if r['status'] not in ('queued','running'):raise RuntimeError('unexpected job state: '+r['status'])
                time.sleep(.2)
            raise RuntimeError('CPU job timed out within 20s; check local Worker startup and loopback access')
        def submit(idem):
            jid=request('/v1/jobs',token,body,idem)['id']
            if request('/v1/jobs',token,body,idem)['id']!=jid:raise RuntimeError('idempotency failure')
            assert_job(jid);return jid
        def verify(jid,idem):
            if request('/v1/jobs',token,body,idem)['id']!=jid:raise RuntimeError('idempotency lost across staged restart')
            assert_job(jid)
        try:
            launch(prior if rollout else ROOT,'baseline' if rollout else 'reference')
            j=submit('quickstart-1');workers=len(procs)-1;first_receipt=round(time.monotonic()-started,3)
            result={'mode':'CPU_REFERENCE_ONLY','result':expected,'idempotency_verified':True,'workers_started':workers,'first_verified_receipt_seconds':first_receipt}
            if serve:
                # Tokens are freshly generated for this loopback-only temporary
                # lab. Do not expose them in command-line arguments or files.
                print(json.dumps({"mode":"LOCAL_CPU_LAB_ONLY","url":base,"tenant_token":env[token],"admin_token":env[conf["admin_token_env"]],"initial_job_id":j,"initial_result":expected,"workers_started":workers,"first_verified_receipt_seconds":first_receipt,"no_gpu":True,"temporary":True}),flush=True)
                # The CLI signal handler below ensures children and the ledger
                # are cleaned up even when stopped by a process supervisor.
                while all(p.poll() is None for p in procs):
                    time.sleep(.2)
                raise RuntimeError("local CPU lab process exited unexpectedly")
            if rollout:
                stop();launch(ROOT,'candidate');verify(j,'quickstart-1');j2=submit('quickstart-2')
                stop();launch(prior,'rollback');verify(j,'quickstart-1');verify(j2,'quickstart-2');submit('quickstart-3')
                result['rollout']={'mode':'CPU_STOPPED_BINARY_SWITCH_ONLY','distinct_checkouts':prior!=ROOT,'same_ledger_used':True,'baseline_and_candidate_results_preserved':True,'idempotency_preserved':True,'post_rollback_job_succeeded':True,'stages':steps,'production_rollback_certified':False}
            return result
        finally:stop()

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    modes=p.add_mutually_exclusive_group()
    modes.add_argument('--rollout',action='store_true',help='disposable CPU binary switching drill, not production upgrade')
    modes.add_argument('--serve',action='store_true',help='temporary loopback CPU API + dashboard; stop with Ctrl+C')
    p.add_argument('--baseline',type=Path,help='explicit trusted prior source checkout; runs its code')
    a=p.parse_args()
    if a.baseline and not a.rollout:p.error('--baseline requires --rollout')
    # Convert termination to normal unwinding rather than leaking child
    # processes. KeyboardInterrupt is caught only after run() cleans up.
    def interrupted(signum,frame):raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,interrupted)
    try:print(json.dumps(run(a.baseline,a.rollout,a.serve),indent=2))
    except KeyboardInterrupt:
        if not a.serve:raise SystemExit(130)

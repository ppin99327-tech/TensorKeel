"""Required actual AF_UNIX transport (no TCP fallback) with two independent fixture processes."""
import argparse,json,os,socket,stat,subprocess,sys,tempfile,time,uuid
from pathlib import Path
from vllm_slice_executor import ModelSlices,ModelSliceError
ROOT=Path(__file__).resolve().parent

def run():
    checks=[]
    def assert_check(name,ok):
        if not ok:raise RuntimeError('UDS acceptance failed: '+name)
        checks.append(name)
    with tempfile.TemporaryDirectory(prefix='gf-uds-lab-') as tmp:
        home=Path(tmp);home.chmod(0o700)
        # Mandatory capability test; EPERM must fail lab and never trigger TCP fallback.
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as probe:
            probe.bind(str(home/'probe.sock'));assert_check('actual_unix_socket_bind',stat.S_ISSOCK((home/'probe.sock').lstat().st_mode))
        (home/'probe.sock').unlink()
        cfg={};models={};slices=[]
        for n,d,k in (('alpha','a',65536),('beta','b',131072)):
            m=home/n;m.mkdir();(m/'tok').mkdir();cfg[n]={'model':m,'manifest':home/(n+'.manifest'),'tokenizer':m/'tok'}
            models[n]={'model_manifest_sha256':d*64,'kv_bytes_per_token':k,'max_context':256,'tokenizer_subpath':'tok'}
            slices.append({'id':n+'-model','tenant':n,'profile':n,'memory_mib':2048,'model_mib':1000,'kv_mib':256,'workspace_mib':512,'max_jobs':2,'max_units':16})
        layout={'device_total_mib':8192,'reserve_mib':2048,'models':models,'slices':slices}
        def launch(s,path):
            return subprocess.Popen([sys.executable,str(ROOT/'tests/model_slice_uds_fixture.py'),str(path),'gf-'+s.id],start_new_session=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,env={'PATH':os.environ.get('PATH','/usr/bin:/bin'),'PYTHONDONTWRITEBYTECODE':'1'})
        b=ModelSlices(layout,'GPU-'+str(uuid.UUID(int=20)),profile_configs=cfg,fixture_launcher=launch,fixture_tokenize={'alpha':lambda x:[ord(c) for c in x],'beta':lambda x:[42]*(2*len(x))},fixture_unix=True,start_timeout=5,lease_timeout=15,idle_seconds=1)
        try:
            def job(n,id,prompt='hello'):return {'id':id,'payload':{'op':'generate','prompt':prompt,'max_tokens':16},'slice_id':n+'-model','slice_layout_sha256':b.layout_digest,'model_profile':n}
            a,z=b.batch_with_assignments([job('alpha','1'),job('beta','2')]);a_i,z_i=(b.instances[n+'-model'] for n in ('alpha','beta'))
            assert_check('actual_two_private_unix_socket_engine_requests',a['usage']['prompt_tokens']==5 and z['usage']['prompt_tokens']==10)
            assert_check('distinct_owned_processes_and_unix_sockets',a_i.proc.pid!=z_i.proc.pid and all(stat.S_ISSOCK(i.path.lstat().st_mode) and i.path.parent.stat().st_mode&0o777==0o700 for i in (a_i,z_i)))
            old=z_i.proc.pid;a,z=b.batch_with_assignments([job('alpha','3','CRASH_FIXTURE'),job('beta','4')])
            assert_check('owned_unix_process_crash_isolated',isinstance(a,ModelSliceError) and z['usage']['prompt_tokens']==10 and z_i.proc.pid==old)
            assert_check('owned_unix_process_restart',b.batch_with_assignments([job('alpha','5')])[0]['usage']['prompt_tokens']==5 and a_i.generation==2)
            a_i.last_used=z_i.last_used=time.monotonic()-2
            with a_i.lock:b.cache_report()
            assert_check('active_slice_not_reclaimed_idle_unix_socket_removed',a_i.proc is not None and z_i.proc is None and not z_i.path.exists())
            b.cache_report();assert_check('idle_independent_reclaim',a_i.proc is None and not a_i.path.exists())
            assert_check('reclaimed_slice_restarts_on_unix_transport',b.batch_with_assignments([job('beta','6')])[0]['usage']['prompt_tokens']==10 and z_i.generation==2)
            b.close();assert_check('owned_processes_and_unix_paths_cleaned',all(i.proc is None and not i.path.exists() for i in (a_i,z_i)))
        finally:b.close()
    return {'scope':'ACTUAL_UNIX_DOMAIN_HTTP_ISOLATED_CPU_FIXTURE','checks':checks,'unix_socket_transport_verified':True,'tcp_fallback_used':False,'actual_vllm_verified':False,'gpu_verified':False}

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--confirm-disposable-fixture',action='store_true',required=True);p.parse_args();print(json.dumps(run(),indent=2))

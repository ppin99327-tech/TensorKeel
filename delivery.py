"""Offline source delivery diagnostics and disposable CPU installation acceptance.
Never contacts a registry, provisions resources, runs arbitrary GPU jobs or deploys production.
"""
import argparse,json,os,shutil,signal,stat,subprocess,sys,tempfile,zipfile
from pathlib import Path
from verify_release import validate,docker_source_check,MAX_UNCOMPRESSED
from gpu_image_delivery import verify_context
from preflight import check
ROOT=Path(__file__).resolve().parent


def availability():
    # Presence only; never follow a configured remote Docker context or connect to a daemon.
    commands={n:bool(shutil.which(n)) for n in ('docker','podman','helm','kubectl','kind','nvidia-smi')}
    sockets={}
    for p in ('/var/run/docker.sock','/run/podman/podman.sock'):
        try:sockets[p]=stat.S_ISSOCK(Path(p).stat().st_mode)
        except OSError:sockets[p]=False
    return {'command_present':commands,'local_system_socket_present':sockets,'nvidia_device_nodes_present':bool(list(Path('/dev').glob('nvidia[0-9]*'))),'engine_connection_verified':False,'gpu_runtime_verified':False}


def cpu_check(root,baseline=None):
    root=Path(root).resolve()
    checks=docker_source_check(root)
    env={'PATH':os.environ.get('PATH','/usr/bin:/bin'),'LC_ALL':'C','PYTHONDONTWRITEBYTECODE':'1'}
    with tempfile.TemporaryDirectory(prefix='gf-validation-home-') as home:
        env['HOME']=home
        args=[sys.executable,'quickstart.py','--rollout']
        if baseline:args+=['--baseline',str(Path(baseline).resolve())]
        p=subprocess.Popen(args,cwd=root,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,start_new_session=True)
        try:stdout,_=p.communicate(timeout=150)
        except BaseException:
            # On timeout/interruption, terminate the disposable child's complete process group.
            try:os.killpg(p.pid,signal.SIGKILL)
            except ProcessLookupError:pass
            p.communicate()
            raise
        if p.returncode:raise RuntimeError('CPU staged verification failed; no installation accepted')
        result=json.loads(stdout)
        if not(result.get('idempotency_verified') and result.get('rollout',{}).get('post_rollback_job_succeeded')):raise RuntimeError('CPU staged evidence incomplete')
    return {'scope':'CPU_SOURCE_INSTALL_ACCEPTANCE','cpu_reference_verified':True,'source_docker_copy_static':checks,'execution':result,'availability':availability(),'container_image_built':False,'gpu_verified':False,'production_deployment_verified':False}


def install(archive,destination,baseline=None):
    target=Path(destination).absolute()
    if target.exists() or target.is_symlink():raise ValueError('new installation destination required')
    # Verify and extract the same private immutable snapshot (defends against source replacement).
    with tempfile.TemporaryDirectory(prefix='gf-release-snapshot-') as tmp:
        snapshot=Path(tmp)/'release.zip'
        with Path(archive).open('rb') as src,snapshot.open('xb') as dst:
            count=0
            while block:=src.read(1024*1024):
                count+=len(block)
                if count>MAX_UNCOMPRESSED:raise ValueError('compressed source archive size cap exceeded')
                dst.write(block)
        root,n=validate(snapshot)
        # Exclusive directory ownership: never replace existing checkout.
        target.mkdir(mode=0o700)
        try:
            with zipfile.ZipFile(snapshot) as z:z.extractall(target)
            installed=target/root
            report=cpu_check(installed,baseline)
            report.update({'manifest_coverage_verified':True,'manifest_files':n,'installed_source':str(installed)})
            (target/'acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
            return report
        except BaseException:
            shutil.rmtree(target)
            raise


def gpu_check(context,config,target_slots):
    image=verify_context(context)
    cfg=json.loads(Path(config).read_text())
    if cfg.get('simulation_only') or not any(w.get('backend') in ('cuda','vllm') for w in cfg.get('workers',{}).values()):raise ValueError('reviewed nonsynthetic GPU inventory required')
    plan=check(cfg,target_slots)
    return {'scope':'GPU_OFFLINE_PLAN_AND_CONTEXT_ONLY','profile':image['profile'],'context_files_verified':len(image['files']),'readiness':plan,'availability':availability(),'operator_review_attested':True,'image_built':False,'image_scanned':False,'hardware_verified':False,'release_ready':False,'blocked_live_gates':['local engine build/scan with fresh advisory DB','real NVIDIA device/driver and reviewed workload','Kubernetes and PostgreSQL HA/PITR','commercial rights and FTO review']}


def main():
    p=argparse.ArgumentParser(description=__doc__);subs=p.add_subparsers(dest='action',required=True)
    q=subs.add_parser('cpu-check');q.add_argument('--baseline',type=Path);q.add_argument('--confirm-trusted-baseline',action='store_true')
    q=subs.add_parser('cpu-install');q.add_argument('--archive',type=Path,required=True);q.add_argument('--destination',type=Path,required=True);q.add_argument('--baseline',type=Path);q.add_argument('--confirm-trusted-baseline',action='store_true');q.add_argument('--confirm-trusted-release',action='store_true',required=True)
    q=subs.add_parser('gpu-check');q.add_argument('--context',type=Path,required=True);q.add_argument('--config',type=Path,required=True);q.add_argument('--target-slots',type=int,default=128);q.add_argument('--confirm-operator-reviewed',action='store_true',required=True)
    subs.add_parser('diagnose')
    a=p.parse_args()
    if a.action=='cpu-check':
        if a.baseline and not a.confirm_trusted_baseline:p.error('external baseline code execution requires explicit trust confirmation')
        result=cpu_check(ROOT,a.baseline)
    elif a.action=='cpu-install':
        if a.baseline and not a.confirm_trusted_baseline:p.error('external baseline code execution requires explicit trust confirmation')
        result=install(a.archive.resolve(),a.destination,a.baseline)
    elif a.action=='diagnose':result={'scope':'LOCAL_AVAILABILITY_ONLY',**availability()}
    else:
        if not 1<=a.target_slots<=128:p.error('target slots must be 1..128')
        result=gpu_check(a.context,a.config,a.target_slots)
    print(json.dumps(result,indent=2))
    # Plan-only checks must not be treated as successful GPU acceptance.
    return 2 if a.action=='gpu-check' else 0

if __name__=='__main__':raise SystemExit(main())

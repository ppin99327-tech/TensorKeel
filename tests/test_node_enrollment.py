"""Read-only discovery fixtures and real durable coordinator registry tests."""
import copy,hashlib,json,os,sys,tempfile,unittest,uuid
from pathlib import Path
from node_enrollment import *
A='GPU-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';B='GPU-bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';C='GPU-cccccccc-cccc-cccc-cccc-cccccccccccc'
KEY=b'x'*32;WRONG=b'y'*32


def gpu(uid=A,pci='00000000:65:00.0',mig='Disabled'):
    return f'{uid}, NVIDIA A100, 40960, {mig}, {pci}, 550.54.15'

def host():return {'ram_total_mib':65536,'ram_available_mib':32768,'disk_total_mib':100000,'disk_free_mib':50000,'logical_cpus':32,'network':[{'name':'eth0','state':'up','mtu':1500,'speed_mbps':10000}]}

def report(node='node-a',revision=1,at=1000,ids=(A,),virt='bare_metal_candidate'):
    return {'schema':REPORT,'node_id':node,'revision':revision,'collected_at':at,'virtualization':virt,'host':host(),'devices':parse_gpus('\n'.join(gpu(x,f'00000000:{i+16:02x}:00.0') for i,x in enumerate(ids)),node),'cuda_driver_max_version':'12.6','mps_detected':False}

class Discovery(unittest.TestCase):
    def test_existing_gpu_parser_and_pci_version_mig_fail_closed(self):
        out=parse_gpus(gpu(A)+'\n'+gpu(B,'0000:66:00.0','[N/A]'),'node-a');self.assertEqual([d['uuid'] for d in out],[A,B]);self.assertEqual(out[1]['pci_bus_id'],'00000000:66:00.0');self.assertEqual(out[0]['driver_version'],'550.54.15')
        for bad in (gpu(A,mig='Enabled'),gpu(A)+'\n'+gpu(A,'0000:66:00.0'),gpu(A)+'\n'+gpu(B),gpu(A,'invalid'),gpu(A).replace('550.54.15','unknown'), ''):
            with self.assertRaises(EnrollmentError):parse_gpus(bad,'node-a')
    def test_host_and_explicit_kube_observation_only_fixed_fields(self):
        calls=[];uid=str(uuid.UUID(int=123));ctx='operator-context'
        def runner(args,**kw):
            calls.append((args,kw))
            if args[0]=='nvidia-smi' and QUERY in args:return gpu(A)+'\n'+gpu(B,'00000000:66:00.0'),0
            if args[0]=='nvidia-smi' and '--version' in args:return 'CUDA Version : 12.6\nPRIVATE_SERIAL=unneeded\n',0
            if args[0]=='ps':return 'systemd\nsecret-process-name\n',0
            if args[:2]==['systemd-detect-virt','--container']:return 'none\n',1
            if args[:2]==['systemd-detect-virt','--vm']:return 'kvm\n',0
            if args[0]=='kubectl':
                self.assertIn('--context='+ctx,args);self.assertIn('get',args);self.assertTrue(kw['kube']);self.assertTrue(args[-1].startswith('jsonpath='))
                if 'node' in args:return uid+'\t2\n',0
                self.assertIn('--field-selector=spec.nodeName=node-a',args)
                return 'Running\t1,1;,;\t\nSucceeded\t2,2;\t\nPending\t,;\t2,2;\n',0
            raise AssertionError(args)
        r=collect_host('node-a',1,kube_context=ctx,runner=runner,host_facts=host,clock=lambda:1000);self.assertEqual(r['virtualization'],'virtual_machine');self.assertEqual(r['cuda_driver_max_version'],'12.6');self.assertEqual(r['kubernetes']['allocatable_gpu'],2);self.assertEqual(r['kubernetes']['pod_summary'],{'total':3,'active':2,'active_gpu_pods':2,'active_gpu_request_hint':3});self.assertEqual(r['kubernetes']['context_sha256'],hashlib.sha256(ctx.encode()).hexdigest());self.assertNotIn(ctx,json.dumps(r));self.assertNotIn('PRIVATE_SERIAL',json.dumps(r));self.assertNotIn('secret-process',json.dumps(r));validate_report(r)
        self.assertEqual(sum(1 for x,_ in calls if x[0]=='kubectl'),2)
        with self.assertRaises(EnrollmentError):observe_kubernetes('-unsafe','node-a',runner)
    def test_bounded_real_process_and_failure(self):
        self.assertEqual(run_bounded([sys.executable,'-c','print("fixture")'],timeout=2,limit=128)[0],'fixture\n')
        with self.assertRaisesRegex(EnrollmentError,'output exceeds'):run_bounded([sys.executable,'-c','print("x"*1000)'],timeout=2,limit=32)
        with self.assertRaisesRegex(EnrollmentError,'timed out'):run_bounded([sys.executable,'-c','import time;time.sleep(3)'],timeout=.1)
    def test_unsupported_mps_container_and_kube_disagreement(self):
        for change in ({'mps_detected':True},{'virtualization':'container_observation'},{'kubernetes':{'context_sha256':'a'*64,'node_uid':str(uuid.UUID(int=1)),'allocatable_gpu':2,'pod_summary':{'total':0,'active':0,'active_gpu_pods':0,'active_gpu_request_hint':0}}}):
            r={**report(),**change};validate_report(r,for_enrollment=False)
            with self.assertRaises(EnrollmentError):validate_report(r)
        r=report();r['credential']='do-not-store'
        with self.assertRaises(EnrollmentError):validate_report(r)

class Registry(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.file=Path(self.temp.name)/'registry.db';self.now=1000
    def reg(self):return EnrollmentRegistry(self.file,clock=lambda:self.now)
    def enroll(self,reg,r,op='operator'):
        c=reg.issue(r['node_id'],r['revision'],op);return reg.register(sign_report(r,c,KEY),KEY)
    def test_actual_registry_signature_replay_immutable_revision_duplicate_uuid(self):
        with self.reg() as db:
            r=report();c=db.issue('node-a',1,'operator');e=sign_report(r,c,KEY)
            bad=copy.deepcopy(e);bad['report']['host']['disk_free_mib']=0
            with self.assertRaisesRegex(EnrollmentError,'signature'):db.register(bad,KEY)
            with self.assertRaisesRegex(EnrollmentError,'signature'):db.register(e,WRONG)
            plan=db.register(e,KEY);self.assertFalse(plan['eligible_for_scheduling']);self.assertFalse(plan['physical_hardware_proven'])
            with self.assertRaisesRegex(EnrollmentError,'replayed'):db.register(e,KEY)
            with self.assertRaisesRegex(EnrollmentError,'revision'):db.issue('node-a',1,'operator')
            c2=db.issue('node-b',1,'operator');e2=sign_report(report('node-b'),c2,KEY)
            with self.assertRaisesRegex(EnrollmentError,'already enrolled'):db.register(e2,KEY)
            r2=report('node-a',2,ids=(B,));p2=self.enroll(db,r2);self.assertNotEqual(p2['plan_sha256'],plan['plan_sha256']);self.assertEqual(db.db.execute('SELECT COUNT(*) FROM plans').fetchone()[0],2)
            self.assertEqual(db.db.execute('SELECT plan_sha256 FROM plans WHERE node_id=? AND revision=1',('node-a',)).fetchone()[0],plan['plan_sha256'])
            # Device A was explicitly removed by a new signed revision before a different node can enroll it.
            db.register(e2,KEY)
        with self.reg() as db:
            s=db.snapshot();self.assertEqual(s['total_devices'],2);self.assertEqual([n['revision'] for n in s['nodes']],[2,1]);self.assertFalse(s['physical_hardware_proven']);self.assertNotIn(KEY.hex(),json.dumps(s));self.assertNotIn(e['signature'],json.dumps(s))
        self.assertEqual(self.file.stat().st_mode&0o777,0o600)
    def test_fresh_nonce_operator_and_private_file(self):
        with self.reg() as db:
            c=db.issue('node-a',1,'operator');r=report(at=999)
            with self.assertRaisesRegex(EnrollmentError,'outside'):sign_report(r,c,KEY)
            e=sign_report(report(),c,KEY);self.now+=121
            with self.assertRaisesRegex(EnrollmentError,'expired'):db.register(e,KEY)
            self.assertEqual(db.snapshot()['nodes'],[])
        self.file.chmod(0o644)
        with self.assertRaisesRegex(EnrollmentError,'private'):self.reg()
    def test_kubernetes_uid_alias_conflict_and_cli_end_to_end(self):
        import subprocess,time
        k={'context_sha256':'a'*64,'node_uid':str(uuid.UUID(int=44)),'allocatable_gpu':1,'pod_summary':{'total':0,'active':0,'active_gpu_pods':0,'active_gpu_request_hint':0}}
        with self.reg() as db:
            self.enroll(db,{**report(),'kubernetes':k})
            duplicate={**report('node-b',ids=(B,)),'kubernetes':k};c=db.issue('node-b',1,'operator')
            with self.assertRaisesRegex(EnrollmentError,'Kubernetes node identity'):db.register(sign_report(duplicate,c,KEY),KEY)
        path=Path(self.temp.name);registry=path/'cli.db';challenge=path/'challenge.json';rp=path/'report.json';env=path/'envelope.json'
        cli=[sys.executable,str(Path(__file__).resolve().parents[1]/'node_enrollment.py')]
        proc_env={**os.environ,'LAB_ENROLL_KEY':KEY.hex()}
        def call(*args):
            r=subprocess.run([*cli,*args],capture_output=True,text=True,env=proc_env,timeout=5)
            self.assertEqual(r.returncode,0,r.stderr);self.assertNotIn(KEY.hex(),r.stdout);return json.loads(r.stdout)
        ch=call('challenge','--registry',str(registry),'--node','node-cli','--revision','1','--operator','test-operator');challenge.write_text(json.dumps(ch))
        rp.write_text(json.dumps(report('node-cli',at=int(time.time()))));signed=call('sign','--report',str(rp),'--challenge',str(challenge),'--key-env','LAB_ENROLL_KEY','--confirm-reviewed-report');env.write_text(json.dumps(signed))
        result=call('register','--registry',str(registry),'--envelope',str(env),'--operator','test-operator','--key-env','LAB_ENROLL_KEY','--confirm-trusted-coordinator');self.assertFalse(result['eligible_for_scheduling'])
        status=call('status','--registry',str(registry));self.assertEqual(status['nodes'][0]['node_id'],'node-cli')

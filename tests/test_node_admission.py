"""Controlled trial review/revocation and fleet failure-domain gates."""
import copy,hashlib,json,os,socket,subprocess,sys,tempfile,time,unittest,uuid
from pathlib import Path
from unittest.mock import patch
import node_enrollment as ne
from node_admission import NodeAdmission,DEFAULT_POLICY,sign_decision,evaluate_posture,collect_kube_posture,fleet_domains,fleet_offline,POSTURE
from test_node_enrollment import report,KEY,A,B


def kube(uid=None,alloc=1):return {'context_sha256':hashlib.sha256(b'isolated').hexdigest(),'node_uid':uid or str(uuid.UUID(int=3)),'allocatable_gpu':alloc,'pod_summary':{'total':0,'active':0,'active_gpu_pods':0,'active_gpu_request_hint':0}}
def posture(r,at=1000,**kw):return {'schema':POSTURE,'node_id':r['node_id'],'observed_at':at,**r['kubernetes'],'ready':True,'unschedulable':False,**kw}

class Admission(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.now=1000
        self.reg=ne.EnrollmentRegistry(Path(self.temp.name)/'reg.db',clock=lambda:self.now);self.addCleanup(self.reg.close)
        self.r=report();self.enroll(self.r);self.a=NodeAdmission(self.reg)
    def enroll(self,r):self.reg.register(ne.sign_report(r,self.reg.issue(r['node_id'],r['revision'],'operator'),KEY),KEY)
    def act(self,action='approve',r=None,p=None):
        r=r or self.r;c=self.a.issue(r['node_id'],r['revision'],action,'operator');return self.a.transition(sign_decision(c,p,'reviewed test fixture',KEY),KEY)
    def test_actual_durable_approve_revoke_replay_freshness_and_new_revision(self):
        c=self.a.issue('node-a',1,'approve','operator');e=sign_decision(c,None,'fixture',KEY)
        wrong=copy.deepcopy(e);wrong['reason_sha256']='a'*64
        with self.assertRaisesRegex(ne.EnrollmentError,'signature'):self.a.transition(wrong,KEY)
        approve=self.a.transition(e,KEY);self.assertTrue(approve['eligible_for_controlled_trial']);self.assertFalse(approve['eligible_for_scheduling']);self.assertFalse(approve['physical_hardware_proven'])
        with self.assertRaisesRegex(ne.EnrollmentError,'replayed'):self.a.transition(e,KEY)
        pending=self.a.issue('node-a',1,'approve','operator')
        self.assertEqual(self.act('revoke')['state'],'revoked');self.assertFalse(self.a.snapshot()['nodes'][0]['eligible_for_controlled_trial'])
        with self.assertRaisesRegex(ne.EnrollmentError,'prior admission'):self.a.transition(sign_decision(pending,None,'old approval',KEY),KEY)
        self.assertTrue(self.act()['eligible_for_controlled_trial']);self.now+=301;self.assertEqual(self.a.snapshot()['nodes'][0]['state'],'expired')
        self.r=report(revision=2,at=self.now,ids=(B,));self.enroll(self.r);self.assertEqual(self.a.snapshot()['nodes'][0]['state'],'revision_changed')
        self.assertTrue(self.act()['eligible_for_controlled_trial']);self.assertEqual(self.reg.db.execute('SELECT COUNT(*) FROM admission_events').fetchone()[0],4)
    def test_resource_and_kube_fail_closed(self):
        r=report();r['kubernetes']=kube();policy={**DEFAULT_POLICY,'require_kubernetes':True}
        p=posture(r);self.assertTrue(evaluate_posture(r,policy,p,1000)['passed'])
        for mod in ({'ready':False},{'unschedulable':True},{'observed_at':600},{'node_uid':str(uuid.UUID(int=4))},{'allocatable_gpu':2},{'pod_summary':{'total':1,'active':1,'active_gpu_pods':1,'active_gpu_request_hint':1}}):self.assertFalse(evaluate_posture(r,policy,{**p,**mod},1000)['passed'])
        low=copy.deepcopy(r);low['host']['disk_free_mib']=1;self.assertFalse(evaluate_posture(low,policy,p,1000)['passed'])
        with self.assertRaises(ne.EnrollmentError):self.a.transition(sign_decision(self.a.issue('node-a',1,'approve','operator'),posture(r),'wrong node posture',KEY),KEY)
    def test_node_admin_server_mapped_decision_keys(self):
        from node_admin import NodeAdmin
        with patch.dict(os.environ,{'LAB_ADMISSION_KEY':KEY.hex()}):
            admin=NodeAdmin(registry=self.reg,operator_env={'operator':'LAB_ADMISSION_KEY'})
            ch=admin.submit({'action':'admission-challenge','node_id':'node-a','revision':1,'operator':'operator','decision':'approve'})
            r=admin.submit({'action':'admission-transition','envelope':sign_decision(ch,None,'lab',KEY)})
            self.assertTrue(r['eligible_for_controlled_trial']);self.assertTrue(admin.status()['admission']['nodes'][0]['eligible_for_controlled_trial']);self.assertFalse(admin.status()['eligible_for_scheduling'])

def fleet(n,simulation=True):
    nodes=[];topo={};summary={'workers':[]};before={'day':1,'completed':{}};after={'day':1,'completed':{}}
    for i in range(n):
        node=f'node-{i//8:02}';uid='GPU-'+str(uuid.UUID(int=i+1));model='NVIDIA H100 PCIe';device={'uuid':uid,'model':model,'total_mib':81920,'mig':'disabled'}
        if node not in topo:topo[node]={'rack':f'rack-{i//32:02}','power':f'power-{i//32:02}'};nodes.append({'node':node,'observed':[]})
        nodes[-1]['observed'].append(device);wid=f'worker-{i:03}';summary['workers'].append({'id':wid,'node':node,'physical_id':uid,'backend':'cuda','profile':'matmul','state':'ready','capacity_bytes':1000000,'telemetry_age_s':1,'telemetry':{**device,'driver':'550.54','uuid':uid}});before['completed'][wid]=0;after['completed'][wid]=1
    return {'nodes':nodes,'simulation_only':simulation},topo,summary,before,after

class Fleet(unittest.TestCase):
    def test_1_2_8_128_distinct_gpu_capacity_failure_domains(self):
        for n in (1,2,8,128):
            i,t,s,b,a=fleet(n);v=fleet_offline(i,t,n,0);self.assertEqual(v['domains']['distinct_uuid_count'],n);self.assertTrue(v['domains']['survivor_target_met']);self.assertFalse(v['hardware_execution_observed']);self.assertFalse(v['eligible_for_scheduling']);self.assertEqual(v['scope'],'OFFLINE_SIMULATION_ONLY')
        i,t,*_=fleet(128);d=fleet_domains(i,t,128,128);self.assertFalse(d['survivor_target_met']);self.assertEqual(d['failure_domain_capacity']['node']['minimum_survivors_after_single_domain_failure'],120);self.assertEqual(d['failure_domain_capacity']['rack']['minimum_survivors_after_single_domain_failure'],96);self.assertTrue(fleet_domains(i,t,128,96)['survivor_target_met'])
        i['nodes'][0]['observed'][1]['uuid']=i['nodes'][0]['observed'][0]['uuid']
        with self.assertRaises(ne.EnrollmentError):fleet_domains(i,t,128,0)
    def test_executable_simulation_gate_exit_status(self):
        cli=[sys.executable,str(Path(__file__).resolve().parents[1]/'node_admission.py'),'fleet-simulate','--expected','128','--cards-per-node','8']
        fail=subprocess.run(cli+['--required-survivors','128'],capture_output=True,text=True,timeout=5);self.assertEqual(fail.returncode,2);self.assertFalse(json.loads(fail.stdout)['domains']['survivor_target_met'])
        ok=subprocess.run(cli+['--required-survivors','96'],capture_output=True,text=True,timeout=5);self.assertEqual(ok.returncode,0);self.assertFalse(json.loads(ok.stdout)['physical_hardware_proven'])
    def test_offline_observed_inventory_completion_consistency_not_live_proof(self):
        i,t,s,b,a=fleet(2,False);r=fleet_offline(i,t,2,0,s,b,a,2);self.assertTrue(r['inventory_consistency']['eligible']);self.assertTrue(r['offline_completion_consistency']['all_workers_completed']);self.assertFalse(r['hardware_execution_observed']);self.assertFalse(r['physical_hardware_proven'])
        s['workers'][0]['telemetry_age_s']=100;self.assertFalse(fleet_offline(i,t,2,0,s)['inventory_consistency']['eligible'])


@unittest.skipUnless(os.environ.get('GF_NODE_KUBE_TOOLS'),'explicit verified disposable Kubernetes API tools not supplied')
class RealKubeApiPosture(unittest.TestCase):
    """Actual isolated API/etcd + kubectl, CPU-only synthetic Node/Pod resource facts."""
    def test_real_readonly_posture_and_signed_trial_decision(self):
        tools=Path(os.environ['GF_NODE_KUBE_TOOLS']).resolve();kubectl=tools/'kubectl';api=tools/'kube-apiserver';etcd=tools/'etcd'
        for p in (kubectl,api,etcd):self.assertTrue(p.is_file() and os.access(p,os.X_OK))
        def port():
            with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]
        with tempfile.TemporaryDirectory(prefix='gf-p0-admission-api-') as d:
            root=Path(d);os.chmod(root,0o700);ports=[port() for _ in range(3)];self.assertEqual(len(set(ports)),3);pa,pe,pp=ports;processes=[];logs=[]
            def call(args,check=True,timeout=20):
                r=subprocess.run([str(x) for x in args],cwd=root,capture_output=True,text=True,timeout=timeout)
                if check and r.returncode:raise RuntimeError('isolated API fixture command failed: '+str(args[0]))
                return r
            def ossl(*args):call(['openssl',*args])
            ca=root/'ca.crt';cak=root/'ca.key';crt=root/'server.crt';key=root/'server.key';client=root/'client.crt';ckey=root/'client.key'
            ossl('req','-x509','-newkey','rsa:2048','-nodes','-keyout',cak,'-out',ca,'-days','1','-subj','/CN=gf-admission-ca')
            ossl('req','-newkey','rsa:2048','-nodes','-keyout',key,'-out',root/'server.csr','-subj','/CN=localhost');(root/'server.ext').write_text('subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth\n');ossl('x509','-req','-in',root/'server.csr','-CA',ca,'-CAkey',cak,'-CAcreateserial','-out',crt,'-days','1','-extfile',root/'server.ext')
            ossl('req','-newkey','rsa:2048','-nodes','-keyout',ckey,'-out',root/'client.csr','-subj','/CN=gf-admission-admin/O=system:masters');(root/'client.ext').write_text('extendedKeyUsage=clientAuth\n');ossl('x509','-req','-in',root/'client.csr','-CA',ca,'-CAkey',cak,'-CAserial',root/'ca.srl','-out',client,'-days','1','-extfile',root/'client.ext')
            ossl('genpkey','-algorithm','RSA','-pkeyopt','rsa_keygen_bits:2048','-out',root/'sa.key');ossl('pkey','-in',root/'sa.key','-pubout','-out',root/'sa.pub')
            cfg=root/'kubeconfig';cfg.write_text(json.dumps({'apiVersion':'v1','kind':'Config','clusters':[{'name':'isolated','cluster':{'server':f'https://127.0.0.1:{pa}','certificate-authority':str(ca)}}],'users':[{'name':'local-admin','user':{'client-certificate':str(client),'client-key':str(ckey)}}],'contexts':[{'name':'isolated','context':{'cluster':'isolated','user':'local-admin'}}],'current-context':'isolated'}));cfg.chmod(0o600)
            def k(*a,**kw):return call([kubectl,'--kubeconfig',cfg,*a],**kw)
            def launch(name,args):
                log=(root/(name+'.log')).open('w+');logs.append(log);p=subprocess.Popen([str(x) for x in args],cwd=root,stdout=log,stderr=log);processes.append(p)
            try:
                eurl=f'http://127.0.0.1:{pe}';peer=f'http://127.0.0.1:{pp}'
                launch('etcd',[etcd,'--name','gf','--data-dir',root/'etcd','--listen-client-urls',eurl,'--advertise-client-urls',eurl,'--listen-peer-urls',peer,'--initial-advertise-peer-urls',peer,'--initial-cluster','gf='+peer])
                launch('api',[api,'--bind-address=127.0.0.1','--advertise-address=127.0.0.1',f'--secure-port={pa}',f'--etcd-servers={eurl}','--service-cluster-ip-range=10.96.0.0/16','--authorization-mode=RBAC','--anonymous-auth=false',f'--client-ca-file={ca}',f'--tls-cert-file={crt}',f'--tls-private-key-file={key}',f'--service-account-signing-key-file={root/"sa.key"}',f'--service-account-key-file={root/"sa.pub"}','--service-account-issuer=https://kubernetes.default.svc'])
                deadline=time.monotonic()+45
                while time.monotonic()<deadline:
                    if any(p.poll() is not None for p in processes):raise RuntimeError('isolated API process exited')
                    ready=k('get','--raw=/readyz','--request-timeout=2s',check=False,timeout=4)
                    if ready.returncode==0 and ready.stdout.strip()=='ok':break
                    time.sleep(.25)
                else:raise RuntimeError('isolated API readiness timeout')
                node=root/'node.json';node.write_text(json.dumps({'apiVersion':'v1','kind':'Node','metadata':{'name':'node-a'}}));k('create','-f',node)
                k('patch','node','node-a','--subresource=status','--type=merge','-p',json.dumps({'status':{'capacity':{'nvidia.com/gpu':'2'},'allocatable':{'nvidia.com/gpu':'2'},'conditions':[{'type':'Ready','status':'True','reason':'Fixture','message':'CPU-only synthetic resource status'}]}}))
                # Real API accepts a synthetic Pending Pod; no kubelet or GPU plugin runs.
                k('create','namespace','gf-admission');k('-n','gf-admission','create','serviceaccount','default')
                pod=root/'pod.json';pod.write_text(json.dumps({'apiVersion':'v1','kind':'Pod','metadata':{'name':'fixture','namespace':'gf-admission'},'spec':{'nodeName':'node-a','automountServiceAccountToken':False,'containers':[{'name':'stub','image':'example.invalid/not-run:fixture','resources':{'limits':{'nvidia.com/gpu':'1'}}}]}}));k('create','-f',pod);k('-n','gf-admission','patch','pod','fixture','--subresource=status','--type=merge','-p','{"status":{"phase":"Pending"}}')
                cmds=[]
                def runner(args,**kw):
                    self.assertEqual(args[0],'kubectl');self.assertIn('get',args);cmds.append(args)
                    with patch.dict(os.environ,{'KUBECONFIG':str(cfg)}):return ne.run_bounded([str(kubectl),*args[1:]],**kw)
                obs=ne.observe_kubernetes('isolated','node-a',runner);self.assertEqual(obs['allocatable_gpu'],2);self.assertEqual(obs['pod_summary']['active_gpu_request_hint'],1)
                with ne.EnrollmentRegistry(root/'reg.db') as registry:
                    ch=registry.issue('node-a',1,'operator');r=report(at=int(time.time()),ids=(A,B));r['kubernetes']=obs;registry.register(ne.sign_report(r,ch,KEY),KEY)
                    controller=NodeAdmission(registry,{**DEFAULT_POLICY,'require_kubernetes':True,'min_gpus':2,'min_free_gpu_hint':1});c=controller.issue('node-a',1,'approve','operator');post=collect_kube_posture('isolated','node-a',runner);self.assertTrue(post['ready']);self.assertFalse(post['unschedulable']);result=controller.transition(sign_decision(c,post,'isolated API CPU fixture',KEY),KEY);self.assertTrue(result['eligible_for_controlled_trial']);self.assertFalse(result['eligible_for_scheduling'])
                    k('patch','node','node-a','--type=merge','-p','{"spec":{"unschedulable":true}}');c=controller.issue('node-a',1,'approve','operator');bad=collect_kube_posture('isolated','node-a',runner);self.assertTrue(bad['unschedulable'])
                    with self.assertRaises(ne.EnrollmentError):controller.transition(sign_decision(c,bad,'blocked node',KEY),KEY)
                    c=controller.issue('node-a',1,'revoke','operator');self.assertFalse(controller.transition(sign_decision(c,None,'reviewed revoke',KEY),KEY)['eligible_for_controlled_trial'])
                self.assertTrue(all('get' in x and 'patch' not in x for x in cmds));self.assertGreaterEqual(len(cmds),8)
            finally:
                for p in reversed(processes):
                    if p.poll() is None:p.terminate()
                    try:p.wait(8)
                    except subprocess.TimeoutExpired:p.kill();p.wait()
                for log in logs:log.close()

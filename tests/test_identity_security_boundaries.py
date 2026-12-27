"""Adversarial HTTP boundary tests; disposable local gateway and synthetic claims/engines."""
import hashlib,http.client,json,threading,time,unittest
from unittest.mock import Mock
from enterprise_identity import EnterpriseIdentity
from gateway import create_server
from hub import Hub,Policy,OrgPolicy,WorkerPolicy
from serving_plane import ServingPlane
from test_serving_engines import Fixture
from test_serving_integration import config,chat

class Boundary(unittest.TestCase):
    def setUp(self):
        self.a=Fixture("engine-fixture-a");self.b=Fixture("engine-fixture-b")
        self.addCleanup(self.a.close);self.addCleanup(self.b.close)
        tenants={t:Policy(1,100,10**8,10000,('matmul',),organization=org) for t,org in [('team-a','one'),('team-b','two')]}
        self.h=Hub(':memory:',tenants,{'cpu':WorkerPolicy('n','demo-cpu-w','matmul',1<<20,1)},organizations={org:OrgPolicy(100,100,10**8,100000) for org in ('one','two')})
        self.addCleanup(self.h.close)
        self.plane=ServingPlane(config(self.a,self.b),tenants);self.addCleanup(self.plane.close);self.plane.router.refresh_health()
        self.audit=[];self.claims={'active':True,'iss':'https://idp.example.invalid/realm','aud':'fabric-api','token_type':'Bearer'}
        cfg={'issuer':self.claims['iss'],'audience':'fabric-api','introspection_url':'https://idp.example.invalid/introspect','client_id':'lab','client_secret_env':'LAB_SECRET','principals':{'alice':{'role':'full','tenant':'team-a','organization':'one'},'bob':{'role':'full','tenant':'team-b','organization':'two'},'viewer':{'role':'viewer'}}}
        self.transport=Mock(side_effect=lambda tok:{**self.claims,'sub':tok,'exp':time.time()+120})
        self.identity=EnterpriseIdentity(cfg,tenants,env={'LAB_SECRET':'synthetic-introspection-secret'},transport=self.transport,audit=self.audit.append)
        self.local='fixture-local-admin-private'
        self.server=create_server(self.h,{hashlib.sha256(self.local.encode()).digest():('admin','admin')},'127.0.0.1',0,identity=self.identity,serving=self.plane)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
        def cleanup():
            self.server.shutdown();self.server.server_close();self.thread.join()
        self.addCleanup(cleanup)
    def call(self,token,path,body=None,mode='oauth2',extra=()):
        c=http.client.HTTPConnection('127.0.0.1',self.server.server_port,timeout=12)
        try:
            c.putrequest('GET' if body is None else 'POST',path);c.putheader('Authorization','Bearer '+token)
            if mode is not None:c.putheader('X-GPU-Fabric-Identity',mode)
            for k,v in extra:c.putheader(k,v)
            payload=None if body is None else json.dumps(body).encode()
            if payload is not None:c.putheader('Content-Type','application/json');c.putheader('Content-Length',str(len(payload)));c.putheader('Idempotency-Key','boundary-fixture')
            c.endheaders(payload);r=c.getresponse();return r.status,r.read()
        finally:c.close()
    def test_local_and_revoked_serving_credentials_never_forwarded(self):
        key=self.plane.ledger.issue_key('team-a','read','boundary',1,'admin')
        self.assertEqual(self.call(self.local,'/admin/summary')[0],401)
        self.assertEqual(self.call(key['secret'],'/v1/models')[0],401)
        self.plane.ledger.revoke_key(key['id'],'admin')
        self.assertEqual(self.call(key['secret'],'/v1/models')[0],401)
        self.assertEqual(self.call(self.local,'/admin/summary',mode=None)[0],200)
        self.assertEqual(self.call('legacy-unknown','/v1/models',mode=None)[0],401)
        self.assertEqual(self.call('alice','/v1/models',extra=[('X-GPU-Fabric-Identity','oauth2')])[0],401)
        self.assertEqual(self.call('alice','/v1/models',extra=[('Authorization','Bearer bob')])[0],401)
        self.assertEqual(self.transport.call_count,0)
        self.assertEqual([x['outcome'] for x in self.audit],['credential_conflict']*3)
        self.assertNotIn(self.local,json.dumps(self.audit))
        self.assertNotIn(key['secret'],json.dumps(self.audit))
    def test_cross_tenant_and_model_attempts_fail_without_engine_calls(self):
        payload={'op':'matmul','a':[[2]],'b':[[3]]}
        job=self.h.submit('team-b','matmul',payload,'other-tenant')
        self.assertEqual(self.call('alice','/v1/jobs/'+job)[0],404)
        self.assertEqual(self.call('alice','/v1/jobs/'+job+'/events')[0],404)
        status,_=self.call('alice','/v1/jobs/'+job+'/cancel',{})
        self.assertIn(status,(404,200));self.assertEqual(self.h.get('team-b',job)['status'],'queued')
        self.assertEqual(self.call('alice','/v1/embeddings',{'model':'embed-model','input':'x'})[0],404)
        self.assertEqual(self.call('bob','/v1/chat/completions',chat())[0],404)
        self.assertEqual(self.call('viewer','/v1/models')[0],403)
        self.assertEqual(self.audit[-1]['outcome'],'forbidden')
        self.assertEqual(self.call('alice','/v1/chat/completions',chat(model='http://127.0.0.1:1'))[0],400)
        self.assertEqual(self.call('alice','/v1/chat/completions',chat(messages=[{'role':'user','content':[{'type':'image_url','image_url':{'url':'http://169.254.169.254/'}}]}]))[0],400)
        self.assertEqual(self.a.posts,[]);self.assertEqual(self.b.posts,[])
    def test_identity_provider_saturation_fail_closed_and_recovers(self):
        # Simulated provider delay, actual HTTP admission and aggregate audit;
        # does not claim a real provider network outage.
        self.identity.slots=threading.BoundedSemaphore(1)
        entered=threading.Event();release=threading.Event();results=[]
        original=self.transport.side_effect
        def held(tok):
            entered.set()
            if not release.wait(4):raise TimeoutError('fixture provider hold timed out')
            return original(tok)
        self.transport.side_effect=held
        t=threading.Thread(target=lambda:results.append(self.call('alice','/v1/models')[0]))
        t.start()
        try:
            self.assertTrue(entered.wait(3))
            self.assertEqual(self.call('bob','/v1/models')[0],401)
            self.assertEqual(self.audit[-1]['outcome'],'busy')
            self.assertEqual(self.transport.call_count,1)
        finally:release.set();t.join()
        self.assertEqual(results,[200]);self.transport.side_effect=original
        self.assertEqual(self.call('bob','/v1/models')[0],200)
        self.assertEqual(self.audit[-1]['outcome'],'accepted')
        self.assertIn('outcome="busy"} 1',self.identity.metrics())
    def test_revocation_during_body_read_prevents_model_dispatch(self):
        issued=self.plane.ledger.issue_key('team-a','full','revocation-boundary',1,'admin')
        accepted=threading.Event()
        original=self.plane.ledger.authenticate_key
        def observe(token):
            result=original(token)
            if result:accepted.set()
            return result
        self.plane.ledger.authenticate_key=observe
        body=json.dumps(chat()).encode();c=http.client.HTTPConnection('127.0.0.1',self.server.server_port,timeout=10)
        try:
            c.putrequest('POST','/v1/chat/completions');c.putheader('Authorization','Bearer '+issued['secret']);c.putheader('Content-Type','application/json');c.putheader('Content-Length',str(len(body)));c.putheader('Idempotency-Key','revoked-during-body');c.endheaders()
            self.assertTrue(accepted.wait(4));self.plane.ledger.revoke_key(issued['id'],'admin');c.send(body)
            r=c.getresponse();self.assertEqual(r.status,401);self.assertNotIn(issued['secret'],r.read().decode())
            self.assertEqual(self.a.posts,[])
        finally:c.close()

    def test_slow_post_admission_expiry_no_mutation_and_audit(self):
        payload=json.dumps({'profile':'matmul','payload':{'op':'matmul','a':[[2]],'b':[[3]]}}).encode()
        c=http.client.HTTPConnection('127.0.0.1',self.server.server_port,timeout=12)
        try:
            c.putrequest('POST','/v1/jobs');c.putheader('Authorization','Bearer alice');c.putheader('X-GPU-Fabric-Identity','oauth2');c.putheader('Content-Type','application/json');c.putheader('Content-Length',str(len(payload)));c.putheader('Idempotency-Key','slow-admission');c.endheaders()
            deadline=time.monotonic()+2
            while not self.audit and time.monotonic()<deadline:time.sleep(.02)
            self.assertEqual(self.audit[-1]['outcome'],'accepted')
            time.sleep(5.15);c.send(payload);r=c.getresponse();self.assertEqual(r.status,401);r.read()
            self.assertEqual(self.audit[-1]['outcome'],'expired_admission')
            self.assertEqual(self.h.summary()['queues'],[])
            self.assertEqual(self.transport.call_count,1)
        finally:c.close()
        status,raw=self.call(self.local,'/admin/metrics',mode=None)
        self.assertEqual(status,200)
        metrics=raw.decode()
        for k in ('credential_conflict','expired_admission'):self.assertIn('outcome="'+k+'"',metrics)
        self.assertIn('outcome="expired_admission"} 1',metrics)
        for value in (self.local,'alice','slow-admission','synthetic-introspection-secret'):self.assertNotIn(value,metrics)

if __name__=='__main__':unittest.main()

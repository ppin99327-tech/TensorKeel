import http.client
import json
import threading
import unittest
from copy import deepcopy
from unittest.mock import Mock, patch

from enterprise_identity import EnterpriseIdentity
from gateway import create_server
from hub import Hub,Policy,OrgPolicy,WorkerPolicy

CFG={
    'issuer':'https://identity.example.invalid/realm', 'audience':'gpu-fabric',
    'introspection_url':'https://identity.example.invalid/introspect','client_id':'fabric',
    'client_secret_env':'INTROSPECTION_SECRET','principals':{
        'user-1':{'role':'read','organization':'org1','tenant':'a'},
        'user-2':{'role':'full','organization':'org2','tenant':'b'},
        'observer':{'role':'viewer'}, 'ops':{'role':'operator'}}}
NOW=1000
CLAIMS={'active':True,'iss':CFG['issuer'],'aud':'gpu-fabric','sub':'user-1','exp':NOW+100,'nbf':NOW-10,'token_type':'Bearer'}
T={'a':Policy(1,10,1000000,1000,('matmul',),organization='org1'),'b':Policy(1,10,1000000,1000,('matmul',),organization='org2')}

class Identity(unittest.TestCase):
    def candidate(self,transport=None,config=None):
        self.audit=Mock()
        return EnterpriseIdentity(config or CFG,T,env={'INTROSPECTION_SECRET':'synthetic-secret'},transport=transport or Mock(return_value=CLAIMS),clock=lambda:NOW,audit=self.audit)

    def test_roles_claims_revocation_and_privacy(self):
        transport=Mock(return_value=CLAIMS);i=self.candidate(transport)
        self.assertEqual(i.authenticate('opaque-fixture')[:2],('tenant_read','a'))
        for change in ({'active':False},{'active':1},{'iss':'https://other.invalid'},{'aud':'another'},{'aud':['gpu-fabric',1]},{'exp':NOW},{'exp':'2000'},{'exp':10**1000},{'nbf':NOW+1},{'sub':'unknown'},{'sub':[]},{'token_type':'Other'}):
            transport.return_value={**CLAIMS,**change};self.assertIsNone(i.authenticate('opaque-fixture'),change)
        transport.return_value={**CLAIMS,'sub':'user-2','role':'admin','aud':['gpu-fabric','another']}
        self.assertEqual(i.authenticate('opaque-fixture')[:2],('tenant','b'))
        transport.side_effect=TimeoutError('secret response')
        self.assertIsNone(i.authenticate('opaque-fixture'))
        self.assertNotIn('opaque-fixture',str(self.audit.call_args_list));self.assertNotIn('user-2',str(self.audit.call_args_list))
        self.assertIn('outcome="unavailable"} 1',i.metrics())

    def test_config_validation(self):
        for update in ({'introspection_url':'http://example.invalid'},{'introspection_url':'https://user:pw@example.invalid'},{'principals':{'user':{'role':'admin'}}},{'principals':{'user':{'role':'full','tenant':'a','organization':'org2'}}},{'max_inflight':0}):
            cfg=deepcopy(CFG);cfg.update(update)
            with self.assertRaises(ValueError):self.candidate(config=cfg)

    def test_outbound_no_redirect_and_bounded_response(self):
        i=self.candidate();r=Mock();r.status=302;r.getheader.return_value='application/json';c=Mock();c.getresponse.return_value=r
        with patch('enterprise_identity.http.client.HTTPSConnection',return_value=c):
            with self.assertRaises(ValueError):i._introspect('opaque-fixture')
        self.assertEqual(c.request.call_count,1);self.assertEqual(c.close.call_count,1)
        r.status=200;r.read.return_value=b'x'*16385
        with patch('enterprise_identity.http.client.HTTPSConnection',return_value=c):
            with self.assertRaises(ValueError):i._introspect('opaque-fixture')
        r.read.return_value=b'{"active":true,"active":false}'
        with patch('enterprise_identity.http.client.HTTPSConnection',return_value=c):
            with self.assertRaises(ValueError):i._introspect('opaque-fixture')

    def test_real_local_gateway_rbac_and_explicit_oauth_mode(self):
        transport=Mock(side_effect=lambda token:{**CLAIMS,'sub':token})
        i=self.candidate(transport);h=Hub(':memory:',T,{'w':WorkerPolicy('n','demo-cpu-w','matmul',1000000,1)},organizations={k:OrgPolicy(100,100,10000000,10000) for k in ('org1','org2')})
        s=create_server(h,{},'127.0.0.1',0,identity=i);thread=threading.Thread(target=s.serve_forever,daemon=True);thread.start()
        def request(token,path,method='GET',body=None,mode='oauth2'):
            c=http.client.HTTPConnection('127.0.0.1',s.server_port,timeout=3)
            headers={'Authorization':'Bearer '+token}
            if mode:headers['X-GPU-Fabric-Identity']=mode
            if body is not None:headers['Content-Type']='application/json';headers['Idempotency-Key']='identity-test-1'
            try:
                c.request(method,path,json.dumps(body) if body is not None else None,headers);r=c.getresponse();return r.status,r.read()
            finally:c.close()
        try:
            self.assertEqual(request('retired-local-token','/v1/usage',mode=None)[0],401)
            self.assertEqual(transport.call_count,0)
            self.assertEqual(request('user-1','/v1/usage')[0],200)
            job=h.submit('b','matmul',{'op':'matmul','a':[[2]],'b':[[3]]},'other-org-job')
            self.assertEqual(request('user-1','/v1/jobs/'+job)[0],404)
            self.assertEqual(request('user-2','/v1/jobs/'+job)[0],200)
            self.assertEqual(request('user-1','/admin/summary')[0],403)
            self.assertEqual(request('user-1','/v1/jobs','POST',{})[0],403)
            self.assertEqual(request('observer','/admin/identity')[0],200)
            self.assertEqual(request('observer','/admin/maintenance','POST',{})[0],403)
            self.assertEqual(request('ops','/admin/summary')[0],200)
            self.assertEqual(request('ops','/admin/maintenance','POST',{'worker':'w','drained':True,'reason':'identity-fixture'})[0],200)
            self.assertTrue(h.events()[0]['actor'].startswith('oidc:'))
            self.assertNotIn('ops',h.events()[0]['actor'])
            self.assertEqual(request('missing','/admin/summary')[0],401)
            self.assertEqual(request('ops','/admin/metrics')[0],200)
            self.assertEqual(request('ops','/admin/summary',mode='anything')[0],401)
            self.assertIn('outcome="forbidden"} 3',i.metrics())
        finally:s.shutdown();s.server_close();thread.join();h.close()

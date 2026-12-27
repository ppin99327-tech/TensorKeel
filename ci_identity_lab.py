"""Real disposable Keycloak + HTTPS GPU Fabric RFC7662 acceptance, no GPU.

Only proven public tarball, synthetic local realm/users; no registration,
external credentials, federation, browser login, or production IdP approval.
"""
import argparse,base64,contextlib,hashlib,http.client,json,os,secrets,signal,socket,ssl,subprocess,tarfile,tempfile,threading,time,uuid
from pathlib import Path
from urllib.parse import urlencode,urlsplit,parse_qs
from urllib.request import build_opener,HTTPSHandler,HTTPCookieProcessor,HTTPRedirectHandler,Request
from urllib.error import HTTPError
from http.cookiejar import CookieJar
from html.parser import HTMLParser
from enterprise_identity import EnterpriseIdentity
from gateway import create_server,tls_context
from hub import Hub,Policy,OrgPolicy,WorkerPolicy

VERSION='26.8.4'
TAR_SHA256='2668ac3b86df262d3ee1356ab90610606d2648ef7f0cce7b718d62be52e9f9cd'
SOURCE=f'https://github.com/keycloak/keycloak/releases/download/{VERSION}/keycloak-{VERSION}.tar.gz'
ROOT=Path(__file__).resolve().parent

def sha(f):
    h=hashlib.sha256()
    for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()

def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]

def request(port,path,tls,method='GET',form=None,body=None,token=None,mode=None):
    headers={};payload=None
    if form is not None:payload=urlencode(form).encode();headers['Content-Type']='application/x-www-form-urlencoded'
    if body is not None:payload=json.dumps(body).encode();headers['Content-Type']='application/json';headers['Idempotency-Key']='idp-lab-fixture'
    if token is not None:headers['Authorization']='Bearer '+token
    if mode is not None:headers['X-GPU-Fabric-Identity']=mode
    c=http.client.HTTPSConnection('127.0.0.1',port,timeout=6,context=tls)
    try:
        c.request(method,path,payload,headers);r=c.getresponse();raw=r.read(1024*1024+1)
        if len(raw)>1024*1024:raise ValueError('oversize local lab response')
        return r.status,json.loads(raw) if raw else None
    finally:c.close()

def stop(p):
    if p.poll() is None:
        try:os.killpg(p.pid,signal.SIGTERM)
        except ProcessLookupError:pass
        try:p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError):os.killpg(p.pid,signal.SIGKILL)
            p.wait(timeout=5)

def run(archive):
    checks=[]
    def verify(name,condition):
        if not condition:raise RuntimeError('identity acceptance failed: '+name)
        checks.append(name)
    with tempfile.TemporaryDirectory(prefix='gf-keycloak-lab-') as tmp:
        root=Path(tmp);os.chmod(root,0o700);home=root/'home';home.mkdir()
        # Hash and extract the same open archive handle, never an unverified path replacement.
        with Path(archive).open('rb') as source:
            if sha(source)!=TAR_SHA256:raise ValueError('Keycloak archive differs from reviewed public release')
            source.seek(0)
            with tarfile.open(fileobj=source,mode='r:gz') as t:t.extractall(root,filter='data')
        kc=root/('keycloak-'+VERSION);cert=root/'tls.crt';key=root/'tls.key'
        env={k:os.environ[k] for k in ('PATH','JAVA_HOME') if k in os.environ};env.update(HOME=str(home),LANG='C.UTF-8',JAVA_OPTS_APPEND='-Djava.awt.headless=true -XX:ActiveProcessorCount=2 -Xmx768m')
        subprocess.run(['openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=127.0.0.1','-addext','subjectAltName=IP:127.0.0.1,DNS:localhost','-keyout',str(key),'-out',str(cert)],env=env,check=True,capture_output=True,timeout=15)
        tls=ssl.create_default_context(cafile=str(cert));tls.minimum_version=ssl.TLSVersion.TLSv1_2
        p=port();callback=f'https://127.0.0.1:{p}/fixture-callback';issuer=f'https://127.0.0.1:{p}/realms/fabric-lab';realm='/realms/fabric-lab/protocol/openid-connect'
        names=('alice','bob','viewer','operator');passwords={n:secrets.token_urlsafe(24) for n in names};subjects={n:str(uuid.uuid4()) for n in names}
        ids={'lab-api':secrets.token_urlsafe(32),'lab-other':secrets.token_urlsafe(32)}
        def client(n,aud):
            return {'clientId':n,'enabled':True,'protocol':'openid-connect','publicClient':False,'secret':ids[n],
                    'standardFlowEnabled':n=='lab-api','redirectUris':[callback] if n=='lab-api' else [],'attributes':{'pkce.code.challenge.method':'S256'} if n=='lab-api' else {},'implicitFlowEnabled':False,'directAccessGrantsEnabled':True,'serviceAccountsEnabled':False,
                    'protocolMappers':[{'name':label,'protocol':'openid-connect','protocolMapper':'oidc-audience-mapper','config':{'included.custom.audience':value,'access.token.claim':'true','id.token.claim':'false','introspection.token.claim':'true'}} for label,value in (('application-audience',aud),('introspection-client-audience',n))]}
        realm_data={'realm':'fabric-lab','enabled':True,'sslRequired':'all','accessTokenLifespan':120,'clients':[client('lab-api','fabric-api'),client('lab-other','not-fabric-api')],
                    'users':[{'id':subjects[n],'username':n,'enabled':True,'emailVerified':True,'firstName':'Lab','lastName':'Fixture','email':n+'@example.invalid','credentials':[{'type':'password','value':passwords[n],'temporary':False}]} for n in names]}
        imp=kc/'data/import';imp.mkdir(parents=True,exist_ok=True);(imp/'fabric-lab-realm.json').write_text(json.dumps(realm_data))
        with (root/'keycloak.log').open('w+') as log:
            proc=subprocess.Popen([str(kc/'bin/kc.sh'),'start-dev','--import-realm','--http-host=127.0.0.1','--http-enabled=false','--https-port='+str(p),'--hostname=https://127.0.0.1:'+str(p),'--https-certificate-file='+str(cert),'--https-certificate-key-file='+str(key)],env=env,cwd=kc,stdout=log,stderr=log,start_new_session=True)
            try:
                deadline=time.monotonic()+240
                while time.monotonic()<deadline:
                    if proc.poll() is not None:raise RuntimeError('Keycloak process exited during startup')
                    try:
                        status,data=request(p,'/realms/fabric-lab/.well-known/openid-configuration',tls)
                        if status==200 and data.get('issuer')==issuer:break
                    except (OSError,http.client.HTTPException,ValueError):pass
                    time.sleep(.5)
                else:raise RuntimeError('Keycloak HTTPS discovery deadline')
                verify('actual_keycloak_https_discovery',data['introspection_endpoint']==issuer+'/protocol/openid-connect/token/introspect')
                def mint(n,client='lab-api'):
                    code,data=request(p,realm+'/token',tls,'POST',form={'grant_type':'password','username':n,'password':passwords[n],'client_id':client,'client_secret':ids[client]})
                    if code!=200 or not data.get('access_token') or not data.get('refresh_token'):raise RuntimeError('synthetic token issuance failed')
                    return data
                # Real interactive authorization-code endpoint and login form, using
                # an isolated HTTP client/cookie jar rather than a browser or real user.
                class NoRedirect(HTTPRedirectHandler):
                    def redirect_request(self,*args,**kwargs):return None
                class LoginForm(HTMLParser):
                    action=None
                    def handle_starttag(self,tag,attrs):
                        a=dict(attrs)
                        if tag=='form' and a.get('id')=='kc-form-login':self.action=a.get('action')
                def authorization_code(name):
                    verifier=secrets.token_urlsafe(48);state=secrets.token_urlsafe(24)
                    challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
                    q=urlencode({'client_id':'lab-api','redirect_uri':callback,'response_type':'code','scope':'openid','state':state,'code_challenge':challenge,'code_challenge_method':'S256'})
                    opener=build_opener(HTTPSHandler(context=tls),HTTPCookieProcessor(CookieJar()),NoRedirect())
                    with opener.open(issuer+'/protocol/openid-connect/auth?'+q,timeout=8) as r:
                        parser=LoginForm();parser.feed(r.read(262144).decode('utf-8'))
                    action=urlsplit(parser.action or '')
                    if (action.scheme,action.hostname,action.port)!=('https','127.0.0.1',p) or not action.path.startswith('/realms/fabric-lab/login-actions/'):
                        raise RuntimeError('unexpected disposable login form destination')
                    try:
                        opener.open(Request(parser.action,urlencode({'username':name,'password':passwords[name],'credentialId':''}).encode(),{'Content-Type':'application/x-www-form-urlencoded'}),timeout=8)
                    except HTTPError as e:
                        loc=urlsplit(e.headers.get('Location',''))
                        if e.code not in (302,303) or (loc.scheme,loc.hostname,loc.port,loc.path)!=('https','127.0.0.1',p,'/fixture-callback'):
                            raise RuntimeError('expected local callback redirect') from None
                        params=parse_qs(loc.query)
                        if params.get('state')!=[state] or len(params.get('code',[]))!=1:raise RuntimeError('invalid callback state/code')
                        return params['code'][0],verifier
                    raise RuntimeError('expected authorization redirect')
                def exchange(code,verifier):
                    return request(p,realm+'/token',tls,'POST',form={'grant_type':'authorization_code','code':code,'code_verifier':verifier,'redirect_uri':callback,'client_id':'lab-api','client_secret':ids['lab-api']})
                code,verifier=authorization_code('alice')
                status,interactive=exchange(code,verifier)
                verify('actual_authorization_code_pkce_with_login_form',status==200 and 'access_token' in interactive)
                verify('authorization_code_replay_denied',exchange(code,verifier)[0]==400)
                code,verifier=authorization_code('alice')
                verify('wrong_pkce_verifier_denied',exchange(code,secrets.token_urlsafe(48))[0]==400)
                # Keycloak can invalidate the original access token after a code
                # replay, as recommended by RFC 6749. Use a fresh independent
                # login/exchange for the positive authorization checks.
                code,verifier=authorization_code('alice')
                status,interactive=exchange(code,verifier)
                verify('fresh_pkce_session_after_negative_cases',status==200 and 'access_token' in interactive)
                tokens={n:mint(n) for n in names};wrong=mint('bob','lab-other')
                verify('real_idp_issued_access_tokens',len({v['access_token'] for v in tokens.values()})==len(names))
                tenants={'a':Policy(1,8,1000000,10000,('matmul',),organization='one'),'b':Policy(1,8,1000000,10000,('matmul',),organization='two')}
                config={'issuer':issuer,'audience':'fabric-api','introspection_url':data['introspection_endpoint'],'client_id':'lab-api','client_secret_env':'LAB_SECRET','ca_file':str(cert),'principals':{subjects['alice']:{'role':'read','tenant':'a','organization':'one'},subjects['bob']:{'role':'full','tenant':'b','organization':'two'},subjects['viewer']:{'role':'viewer'},subjects['operator']:{'role':'operator'}}}
                audit=[];identity=EnterpriseIdentity(config,tenants,env={'LAB_SECRET':ids['lab-api']},audit=audit.append)
                verify('pkce_access_token_maps_to_reviewed_subject',(identity.authenticate(interactive['access_token']) or ())[:2]==('tenant_read','a'))
                # Observe actual provider claims, without emitting them in reports.
                for n in names:verify('actual_introspection_'+n,identity.authenticate(tokens[n]['access_token']) is not None)
                with contextlib.closing(Hub(':memory:',tenants,{'w':WorkerPolicy('n','demo-cpu-w','matmul',1000000,1)},organizations={'one':OrgPolicy(10,10,10000000,100000),'two':OrgPolicy(10,10,10000000,100000)})) as h:
                    local_token=secrets.token_urlsafe(32);srv=create_server(h,{hashlib.sha256(local_token.encode()).digest():('viewer','local-viewer')},'127.0.0.1',0,tls_context(str(cert),str(key)),identity=identity);t=threading.Thread(target=srv.serve_forever,daemon=True);t.start()
                    try:
                        def call(n,path,method='GET',body=None,mode='oauth2',token=None):return request(srv.server_port,path,tls,method,body=body,token=tokens[n]['access_token'] if token is None else token,mode=mode)
                        verify('actual_https_tenant_role',call('alice','/v1/usage')[0]==200)
                        verify('actual_pkce_session_authorized_at_gateway',call('alice','/v1/usage',token=interactive['access_token'])[0]==200)
                        verify('local_token_with_oauth_marker_denied_before_introspection',call('alice','/admin/identity',token=local_token)[0]==401 and audit[-1]['outcome']=='credential_conflict')
                        verify('reserved_serving_key_with_oauth_marker_denied',call('alice','/v1/models',token='gfsk_'+secrets.token_urlsafe(32))[0]==401 and audit[-1]['outcome']=='credential_conflict')
                        verify('local_token_still_authorized_in_local_mode',call('alice','/admin/identity',mode=None,token=local_token)[0]==200)

                        payload={'profile':'matmul','payload':{'op':'matmul','a':[[2]],'b':[[3]]}}
                        verify('read_only_submit_denied',call('alice','/v1/jobs','POST',payload)[0]==403)
                        code,result=call('bob','/v1/jobs','POST',payload);verify('full_tenant_submit',code==202);jid=result['id']
                        verify('cross_organization_job_denied',call('alice','/v1/jobs/'+jid)[0]==404 and call('bob','/v1/jobs/'+jid)[0]==200)
                        verify('wrong_audience_denied',call('bob','/v1/usage',token=wrong['access_token'])[0]==401)
                        verify('refresh_token_not_accepted_as_access_token',call('alice','/v1/usage',token=tokens['alice']['refresh_token'])[0]==401)
                        verify('legacy_token_mode_not_forwarded',call('bob','/v1/usage',mode=None)[0]==401)
                        verify('viewer_read_allowed_operator_write_denied',call('viewer','/admin/identity')[0]==200 and call('viewer','/admin/maintenance','POST',{'worker':'w','drained':True,'reason':'lab'})[0]==403)
                        verify('operator_audited_mutation',call('operator','/admin/maintenance','POST',{'worker':'w','drained':True,'reason':'lab'})[0]==200 and h.events()[0]['actor'].startswith('oidc:'))
                        # RFC7009 refresh-token revocation invalidates the local session.
                        code,_=request(p,realm+'/revoke',tls,'POST',form={'token':tokens['bob']['refresh_token'],'token_type_hint':'refresh_token','client_id':'lab-api','client_secret':ids['lab-api']})
                        verify('actual_idp_revocation_endpoint',code==200)
                        until=time.monotonic()+8
                        while time.monotonic()<until and call('bob','/v1/usage')[0]!=401:time.sleep(.25)
                        verify('revoked_session_access_denied',call('bob','/v1/usage')[0]==401)
                        untrusted=EnterpriseIdentity({k:v for k,v in config.items() if k!='ca_file'},tenants,env={'LAB_SECRET':ids['lab-api']},audit=audit.append)
                        verify('untrusted_tls_certificate_denied',untrusted.authenticate(tokens['alice']['access_token']) is None)
                        audit_text=json.dumps(audit)
                        verify('no_raw_idp_secrets_in_audit',all(x not in audit_text for x in list(passwords.values())+list(ids.values())+[v['access_token'] for v in tokens.values()]+list(subjects.values())+[interactive['access_token'],local_token]))
                    finally:srv.shutdown();srv.server_close();t.join(timeout=5)
            except Exception:
                # No provider log/body output: may contain test credentials or token data.
                log.flush();raise
            finally:stop(proc)
    return {'scope':'ACTUAL_SELF_HOSTED_KEYCLOAK_HTTPS_TOKEN_INTROSPECTION_LAB','provider_version':VERSION,'provider_archive_sha256':TAR_SHA256,'provider_source':SOURCE,'checks':checks,'actual_external_idp':True,'authorization_code_pkce_http_login_verified':True,'browser_sso_verified':False,'mfa_verified':False,'production_idp_ha_verified':False,'gpu_verified':False}

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--confirm-disposable-local-idp',action='store_true',required=True);a=p.parse_args()
    print(json.dumps(run(a.archive),indent=2))

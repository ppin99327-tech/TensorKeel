"""Optional OAuth 2.0 RFC 7662 access-token introspection and explicit local RBAC.

The issuer is the authority validating token signatures, revocation and credentials.
No JWT claims, forwarding headers or user-provided roles are trusted locally.
"""
import base64
import hashlib
import http.client
import json
import math
import os
import re
import ssl
import sys
import threading
import time
from collections import Counter
from urllib.parse import quote_plus, urlencode, urlsplit

_ROLES = {'read': 'tenant_read', 'submit': 'tenant_submit', 'full': 'tenant'}
_OUTCOMES = ('accepted','inactive','claims','unmapped','unavailable','busy','forbidden','credential_conflict','expired_admission')
_LIMIT = 16 * 1024


def _https(url):
    p = urlsplit(url)
    if p.scheme != 'https' or not p.hostname or p.username or p.password or p.query or p.fragment:
        raise ValueError('identity requires fixed HTTPS endpoint/issuer')
    # Ensure invalid or ambiguous ports are rejected at startup.
    _ = p.port
    return p


def _string(v, maximum=256):
    return isinstance(v, str) and 0 < len(v) <= maximum and not any(ord(c)<32 or ord(c)==127 for c in v)


def _epoch(v):
    return type(v) in (int,float) and -2**53 <= v <= 2**53 and math.isfinite(v)


def _pairs(items):
    result = {}
    for k,v in items:
        if k in result:
            raise ValueError('duplicate claim')
        result[k] = v
    return result


class EnterpriseIdentity:
    def __init__(self, config, tenants, *, env=None, transport=None, clock=time.time, audit=None):
        if not isinstance(config,dict) or set(config)-{'issuer','audience','introspection_url','client_id','client_secret_env','principals','timeout_seconds','max_inflight','ca_file'}:
            raise ValueError('invalid identity configuration')
        self.issuer=config['issuer']; _https(self.issuer)
        self.endpoint=_https(config['introspection_url'])
        self.audience=config['audience']
        if not _string(self.audience) or not _string(config['client_id']) or not _string(config['client_secret_env']):
            raise ValueError('invalid identity audience or client configuration')
        self.secret_env=config['client_secret_env'];self.client_id=config['client_id']
        self.env=os.environ if env is None else env
        if not _string(self.env.get(self.secret_env),4096):raise ValueError('identity introspection client credential missing')
        self.timeout=config.get('timeout_seconds',2)
        limit=config.get('max_inflight',8)
        if type(limit) is not int or not 1<=limit<=32 or type(self.timeout) not in (float,int) or not 0.1<=self.timeout<=5:
            raise ValueError('invalid identity outbound limits')
        self.slots=threading.BoundedSemaphore(limit)
        self.context=ssl.create_default_context(cafile=config.get('ca_file'))
        self.context.minimum_version=ssl.TLSVersion.TLSv1_2
        self.clock=clock; self.transport=transport or self._introspect
        self.audit=audit or self._stderr_audit; self.lock=threading.Lock(); self.counts=Counter()
        self.principals={}
        users = config['principals']
        if not isinstance(users,dict) or not 1<=len(users)<=10000:raise ValueError('invalid identity allowlist')
        for sub, binding in users.items():
            if not _string(sub) or not isinstance(binding,dict):raise ValueError('invalid identity binding')
            role=binding.get('role');actor='oidc:'+hashlib.sha256((self.issuer+'\0'+sub).encode()).hexdigest()[:32]
            if role in _ROLES:
                if set(binding)!={'role','tenant','organization'}:raise ValueError('tenant identity requires explicit organization')
                t=binding['tenant'];org=binding['organization']
                if not _string(t) or not _string(org) or t not in tenants or tenants[t].organization!=org:
                    raise ValueError('identity tenant and organization mismatch')
                self.principals[sub]=(_ROLES[role],t,actor)
            elif role in ('viewer','operator'):
                if set(binding)!={'role'}:raise ValueError('cluster role cannot be scoped to tenant')
                self.principals[sub]=(role,actor,actor)
            else:raise ValueError('identity cannot grant admin/service roles')

    @staticmethod
    def _stderr_audit(entry):
        print(json.dumps(entry,separators=(',',':')),file=sys.stderr,flush=True)

    def _introspect(self, token):
        secret=self.env.get(self.secret_env)
        if not _string(secret,4096):raise ValueError('identity introspection credential missing')
        # OAuth 2.0 client_secret_basic form-encodes both credential components.
        auth=base64.b64encode((quote_plus(self.client_id)+':'+quote_plus(secret)).encode()).decode('ascii')
        body=urlencode({'token':token,'token_type_hint':'access_token'}).encode('ascii')
        c=http.client.HTTPSConnection(self.endpoint.hostname,self.endpoint.port,timeout=self.timeout,context=self.context)
        try:
            c.request('POST',self.endpoint.path or '/',body,{'Authorization':'Basic '+auth,'Content-Type':'application/x-www-form-urlencoded','Accept':'application/json'})
            response=c.getresponse()
            if response.status!=200 or response.getheader('Content-Type','').split(';',1)[0].strip().lower()!='application/json':
                raise ValueError('identity provider response rejected')
            raw=response.read(_LIMIT+1)
            if len(raw)>_LIMIT:raise ValueError('identity provider response too large')
            return json.loads(raw.decode('utf-8'),object_pairs_hook=_pairs,parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite claim')))
        finally:c.close()

    def _record(self, outcome, principal=None):
        with self.lock:self.counts[outcome]+=1
        entry={'event':'enterprise_identity','time':int(self.clock()),'outcome':outcome}
        if principal:entry.update({'actor':principal[2],'role':principal[0]})
        self.audit(entry)

    def forbidden(self, principal):
        if len(principal)==3 and principal[2].startswith('oidc:'):self._record('forbidden',principal)

    def credential_conflict(self):
        # Neither the local credential nor its digest belongs in the IdP/audit.
        self._record('credential_conflict')

    def expired_admission(self, principal):
        self._record('expired_admission',principal)

    def authenticate(self, token):
        session = self.authenticate_session(token)
        return session[0] if session else None

    def authenticate_session(self, token):
        """Return principal and a bounded monotonic request admission deadline."""
        if not self.slots.acquire(blocking=False):
            self._record('busy');return None
        try:
            try:claims=self.transport(token)
            except (OSError,ValueError,http.client.HTTPException,UnicodeError,RecursionError):
                self._record('unavailable');return None
            if not isinstance(claims,dict) or claims.get('active') is not True:
                self._record('inactive');return None
            aud=claims.get('aud');exp=claims.get('exp');nbf=claims.get('nbf',0);sub=claims.get('sub')
            now=self.clock()
            # Minimum 5 second validity ensures the existing 5 second bounded SSE stream cannot outlive a token by design.
            if (claims.get('iss')!=self.issuer or not (aud==self.audience or isinstance(aud,list) and all(isinstance(a,str) for a in aud) and self.audience in aud)
                or not _epoch(exp) or exp<now+5
                or not _epoch(nbf) or nbf>now or not _string(sub)
                or ('token_type' in claims and (not isinstance(claims['token_type'],str) or claims['token_type'].lower()!='bearer'))):
                self._record('claims');return None
            principal=self.principals.get(sub)
            if principal is None:self._record('unmapped');return None
            deadline=time.monotonic()+min(5.0,max(0.0,exp-now))
            self._record('accepted',principal);return principal,deadline
        finally:self.slots.release()

    def metrics(self):
        with self.lock:
            return '# TYPE gpu_fabric_identity_decisions_total counter\n'+''.join(f'gpu_fabric_identity_decisions_total{{outcome="{k}"}} {self.counts[k]}\n' for k in _OUTCOMES)

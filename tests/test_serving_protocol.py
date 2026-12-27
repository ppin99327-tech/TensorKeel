"""Real loopback HTTP/SSE protocol fixture. No GPU, external model, or actual billing."""
import base64
import struct
import zlib
import http.client
import http.server
import json
import threading
import unittest
from serving_protocol import ServingProtocol,ProtocolError,normalize,MAX_BODY


class FixturePlane:
    def __init__(self):self.calls=[];self.closed=0;self.mode='ok';self.start_tokens=None;self.anthropic=False;self.vision=False
    def models(self,tenant):
        if tenant=='alpha':return [{'id':'local-a','capabilities':['chat','completion','embedding','rerank']+(['anthropic_stream'] if self.anthropic else [])+(['vision'] if self.vision else []),'created':1}]
        return [{'id':'local-b','capabilities':['chat']}]
    def result(self,n):
        base={'id':'receipt123','model':n['model'],'created':123,'usage':{'input_tokens':7,'output_tokens':2}}
        if n['operation']=='embedding':return {**base,'embeddings':[[1.,0.]]*len(n['input']),'usage':{'input_tokens':7,'output_tokens':0}}
        if n['operation']=='rerank':return {**base,'results':[{'index':i,'relevance_score':1-i/10} for i in range(n['input']['top_n'])],'usage':{'input_tokens':7,'output_tokens':0}}
        return {**base,'text':'hello 🌱','finish_reason':'stop'}
    def invoke(self,t,n,k):
        self.calls.append(('invoke',t,n,k))
        if self.mode=='typed_error':raise ProtocolError(429,'quota_exceeded','PRIVATE_SECRET')
        if self.mode=='raw_error':raise RuntimeError('PRIVATE_SECRET')
        r=self.result(n)
        if self.mode=='bad_usage':r['usage']=None
        if self.mode=='wrong_model':r['model']='another-private-model'
        if self.mode=='filtered':r['finish_reason']='content_filter'
        if self.mode=='bad_vector':r['embeddings']=[[float('nan'),0.]]
        return r
    def stream(self,t,n,k):
        self.calls.append(('stream',t,n,k))
        try:
            if self.mode=='before_start':raise ProtocolError(503,'capacity_unavailable','PRIVATE_SECRET')
            yield {'type':'start','id':'receipt123','model':n['model'],'created':123,'input_tokens':self.start_tokens}
            yield {'type':'delta','text':'hello '}
            if self.mode=='broken':raise RuntimeError('PRIVATE_SECRET')
            yield {'type':'delta','text':'🌱'}
            if self.mode=='no_done':return
            r=self.result(n)
            if self.mode=='bad_usage':r['usage']=None
            if self.mode=='mismatched_text':r['text']='not streamed'
            yield {'type':'done','result':r}
            if self.mode=='duplicate_done':yield {'type':'done','result':r}
        finally:self.closed+=1


class LocalHttp(unittest.TestCase):
    def setUp(self):
        self.plane=FixturePlane();self.protocol=ServingProtocol(self.plane);protocol=self.protocol
        principals={'alpha':('tenant','alpha'),'readonly':('tenant_read','alpha'),'submit':('tenant_submit','alpha'),'beta':('tenant','beta'),'worker':('worker','alpha')}
        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self,*_):pass
            def do_GET(self):self.run_request(None)
            def do_POST(self):self.run_request(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
            def run_request(self,body):
                auth=self.headers.get('Authorization','');principal=principals.get(auth.removeprefix('Bearer '))
                r=protocol.handle(self.command,self.path,self.headers,body,principal);self.send_response(r.status);self.send_header('Content-Type',r.content_type);self.send_header('Connection','close');self.end_headers();self.close_connection=True
                if r.stream:
                    try:
                        for x in r.stream:self.wfile.write(x);self.wfile.flush()
                    finally:r.stream.close()
                else:self.wfile.write(json.dumps(r.body,ensure_ascii=False).encode())
        self.srv=http.server.ThreadingHTTPServer(('127.0.0.1',0),Handler);self.thread=threading.Thread(target=self.srv.serve_forever,daemon=True);self.thread.start()
        self.addCleanup(self.srv.server_close);self.addCleanup(self.thread.join);self.addCleanup(self.srv.shutdown)
    def request(self,path,body=None,token='alpha',extra=None,idem='one'):
        headers={'Authorization':'Bearer '+token}
        if body is not None:headers['Content-Type']='application/json'
        if idem is not None:headers['Idempotency-Key']=idem
        headers.update(extra or {})
        c=http.client.HTTPConnection('127.0.0.1',self.srv.server_port,timeout=5)
        try:
            c.request('GET' if body is None else 'POST',path,json.dumps(body).encode() if body is not None else None,headers);r=c.getresponse();raw=r.read().decode();ctype=r.getheader('Content-Type');return r.status,ctype,raw if ctype=='text/event-stream' else json.loads(raw)
        finally:c.close()
    def chat(self,**extra):return {'model':'local-a','messages':[{'role':'user','content':'hello'}],**extra}
    def test_actual_http_allowlist_tenant_roles_and_shapes(self):
        code,_,r=self.request('/v1/models');self.assertEqual(code,200);self.assertEqual([x['id'] for x in r['data']],['local-a'])
        self.assertEqual(self.request('/v1/models',token='submit')[0],403);self.assertEqual(self.request('/v1/models',token='worker')[0],403);self.assertEqual(self.request('/v1/models',token='bad')[0],401)
        self.assertEqual(self.request('/v1/chat/completions',self.chat(),token='beta')[0],404)
        self.assertEqual(self.request('/v1/chat/completions',self.chat(),token='readonly')[0],403)
        self.assertEqual(self.plane.calls,[])
        code,_,r=self.request('/v1/chat/completions',self.chat(max_completion_tokens=8),token='submit');self.assertEqual(code,200);self.assertEqual(r['object'],'chat.completion');self.assertEqual(r['choices'][0]['message']['content'],'hello 🌱');self.assertEqual(r['usage'],{'prompt_tokens':7,'completion_tokens':2,'total_tokens':9})
        self.assertEqual(self.plane.calls[-1][1],'alpha');self.assertEqual(self.plane.calls[-1][2]['max_tokens'],8)
        code,_,r=self.request('/v1/completions',{'model':'local-a','prompt':'hi','stop':['END']});self.assertEqual(code,200);self.assertEqual(r['choices'][0]['text'],'hello 🌱');self.assertEqual(self.plane.calls[-1][2]['stop'],['END'])
        code,_,r=self.request('/v1/embeddings',{'model':'local-a','input':['a','b']});self.assertEqual(code,200);self.assertEqual([x['index'] for x in r['data']],[0,1]);self.assertEqual(r['usage']['total_tokens'],7)
        code,_,r=self.request('/v1/rerank',{'model':'local-a','query':'q','documents':['a','b'],'top_n':1});self.assertEqual(code,200);self.assertEqual(r['results'],[{'index':0,'relevance_score':1.0}])
    def test_explicit_unsupported_and_bad_parameters_never_invoke(self):
        for body in (self.chat(tools=[]),self.chat(n=2),self.chat(max_tokens=0),self.chat(max_tokens=1,max_completion_tokens=1),self.chat(temperature=True),self.chat(stream_options={'include_usage':True}),self.chat(messages=[{'role':'user','content':[{'type':'image_url','image_url':{'url':'https://example.invalid'}}]}]),self.chat(model='https://example.invalid'),self.chat(messages=[{'role':'user','content':'x'*65537}])):
            self.assertEqual(self.request('/v1/chat/completions',body)[0],400,body.keys())
        self.assertEqual(self.request('/v1/chat/completions',self.chat(),idem=None)[0],400)
        self.assertEqual(self.request('/v1/embeddings',{'model':'local-a','input':[1,2]})[0],400)
        self.assertEqual(self.plane.calls,[])
        reply=self.protocol.handle('POST','/v1/chat/completions',{'Idempotency-Key':['x','x']},self.chat(),('tenant','alpha'));self.assertEqual(reply.status,400)
    @staticmethod
    def png_uri(width=1,height=1):
        def chunk(kind,data):return struct.pack('>I',len(data))+kind+data+struct.pack('>I',zlib.crc32(kind+data)&0xffffffff)
        # Tiny real 8-bit RGB PNG; a deliberately inconsistent dimensions
        # argument tests header rejection without allocating huge pixel data.
        raw=b'\x89PNG\r\n\x1a\n'+chunk(b'IHDR',struct.pack('>IIBBBBB',width,height,8,2,0,0,0))+chunk(b'IDAT',zlib.compress(b'\x00\x11\x22\x33'))+chunk(b'IEND',b'')
        return 'data:image/png;base64,'+base64.b64encode(raw).decode('ascii')
    def test_opt_in_inline_vision_http_and_exact_normalization(self):
        uri=self.png_uri();blocks=[{'type':'text','text':'describe this image'},{'type':'image_url','image_url':{'url':uri}}]
        req=self.chat(messages=[{'role':'user','content':blocks}]);self.assertNotIn('vision',self.request('/v1/models')[2]['data'][0]['capabilities'])
        self.assertEqual(self.request('/v1/chat/completions',req)[0],404);self.assertEqual(self.plane.calls,[])
        self.plane.vision=True;self.assertIn('vision',self.request('/v1/models')[2]['data'][0]['capabilities'])
        code,_,res=self.request('/v1/chat/completions',req);self.assertEqual(code,200);self.assertEqual(res['choices'][0]['message']['content'],'hello 🌱');self.assertEqual(self.plane.calls[-1][2]['input'],req['messages'])
        count=len(self.plane.calls)
        self.assertEqual(self.request('/v1/chat/completions',{**req,'stream':True})[0],400);self.assertEqual(len(self.plane.calls),count)
        self.plane.vision=False;text_only=self.chat(messages=[{'role':'user','content':[{'type':'text','text':'a'},{'type':'text','text':'b'}]}])
        self.assertEqual(self.request('/v1/chat/completions',text_only)[0],200);self.assertEqual(self.plane.calls[-1][2]['input'],[{'role':'user','content':'ab'}])
    def test_vision_remote_invalid_base64_bytes_dimensions_and_count_rejected(self):
        self.plane.vision=True;uri=self.png_uri()
        def image(url):return {'type':'image_url','image_url':{'url':url}}
        def req(blocks,role='user'):return self.chat(messages=[{'role':role,'content':blocks}])
        invalid=['http://127.0.0.1:8080/secret','https://example.invalid/img.png','file:///etc/passwd','//169.254.169.254/foo','data:image/jpeg;base64,AAAA','data:image/png;base64,not-valid!!!','data:image/png;base64,AAAA',self.png_uri(2049,1),'data:image/png;base64,'+base64.b64encode(b'x'*(128*1024+1)).decode()]
        for value in invalid:self.assertEqual(self.request('/v1/chat/completions',req([image(value)]))[0],400)
        self.assertEqual(self.request('/v1/chat/completions',req([image(uri)],'system'))[0],400)
        self.assertEqual(self.request('/v1/chat/completions',req([image(uri),image(uri),image(uri)]))[0],400)
        self.assertEqual(self.request('/v1/chat/completions',self.chat(messages=[{'role':'user','content':[image(uri),image(uri)]},{'role':'user','content':[image(uri)]}]))[0],400)
        self.assertEqual(self.request('/v1/chat/completions',req([{'type':'image_url','image_url':{'url':uri,'detail':'high'}}]))[0],400)
        self.assertEqual(self.request('/v1/chat/completions',req([image('x'*(MAX_BODY+1))]))[0],413)
        anthropic={'model':'local-a','messages':[{'role':'user','content':[{'type':'image','source':{'type':'base64','media_type':'image/png','data':uri.split(',')[1]}}]}],'max_tokens':8}
        self.assertEqual(self.request('/v1/messages',anthropic,extra={'anthropic-version':'2023-06-01'})[0],400)
        self.assertEqual(self.plane.calls,[])
    def test_actual_openai_sse_authoritative_usage_finish_and_no_retry(self):
        code,ctype,raw=self.request('/v1/chat/completions',self.chat(stream=True,stream_options={'include_usage':True}));self.assertEqual((code,ctype),(200,'text/event-stream'))
        frames=[json.loads(x[6:]) for x in raw.splitlines() if x.startswith('data: ') and x!='data: [DONE]']
        self.assertEqual(frames[0]['choices'][0]['delta']['role'],'assistant');self.assertEqual(frames[-2]['choices'][0]['finish_reason'],'stop');self.assertEqual(frames[-1]['choices'],[]);self.assertEqual(frames[-1]['usage']['total_tokens'],9);self.assertTrue(raw.endswith('data: [DONE]\n\n'))
        self.assertEqual(len({x['id'] for x in frames}),1);self.assertEqual(len(self.plane.calls),1);self.assertEqual(self.plane.closed,1)
        self.plane.mode='broken';_,_,raw=self.request('/v1/completions',{'model':'local-a','prompt':'hi','stream':True});self.assertIn('"error"',raw);self.assertNotIn('[DONE]',raw);self.assertNotIn('PRIVATE_SECRET',raw);self.assertEqual(len(self.plane.calls),2)
        for mode in ('no_done','bad_usage','mismatched_text','duplicate_done'):
            self.plane.mode=mode;_,_,raw=self.request('/v1/chat/completions',self.chat(stream=True));self.assertIn('"error"',raw);self.assertNotIn('[DONE]',raw)
        self.plane.mode='before_start';code,ctype,r=self.request('/v1/chat/completions',self.chat(stream=True));self.assertEqual((code,ctype),(503,'application/json'));self.assertNotIn('PRIVATE_SECRET',str(r))
    def test_anthropic_messages_version_text_and_stream_capability(self):
        req={'model':'local-a','messages':[{'role':'user','content':[{'type':'text','text':'question'}]}],'system':'instruction','max_tokens':10};hdr={'anthropic-version':'2023-06-01'}
        self.assertEqual(self.request('/v1/messages',req)[0],400);self.assertEqual(self.request('/v1/messages',req,extra={**hdr,'anthropic-beta':'tools'})[0],400)
        code,_,r=self.request('/v1/messages',req,extra=hdr);self.assertEqual(code,200);self.assertEqual(r['type'],'message');self.assertEqual(r['content'][0]['text'],'hello 🌱');self.assertEqual(r['stop_reason'],'end_turn');self.assertEqual(r['usage']['input_tokens'],7);self.assertEqual(self.plane.calls[-1][2]['input'][0],{'role':'system','content':'instruction'})
        count=len(self.plane.calls);self.assertEqual(self.request('/v1/messages',{**req,'stream':True},extra=hdr)[0],400);self.assertEqual(len(self.plane.calls),count)
        self.plane.anthropic=True;self.plane.start_tokens=7;code,_,raw=self.request('/v1/messages',{**req,'stream':True},extra=hdr);self.assertEqual(code,200)
        kinds=[x[7:] for x in raw.splitlines() if x.startswith('event: ')];self.assertEqual(kinds,['message_start','content_block_start','content_block_delta','content_block_delta','content_block_stop','message_delta','message_stop']);self.assertNotIn('[DONE]',raw);self.assertIn('"input_tokens":7',raw);self.assertIn('"output_tokens":2',raw)
        self.plane.start_tokens=None;code,ctype,r=self.request('/v1/messages',{**req,'stream':True},extra=hdr);self.assertEqual((code,ctype),(502,'application/json'));self.assertEqual(r['type'],'error')
    def test_backend_errors_and_disconnect_do_not_leak_or_retry(self):
        for mode,expected in (('typed_error',429),('raw_error',502),('bad_usage',502),('wrong_model',502)):
            self.plane.mode=mode;code,_,r=self.request('/v1/chat/completions',self.chat());self.assertEqual(code,expected);self.assertNotIn('PRIVATE_SECRET',str(r));self.assertNotIn('another-private-model',str(r))
        self.plane.mode='filtered';self.assertEqual(self.request('/v1/chat/completions',self.chat())[2]['choices'][0]['finish_reason'],'content_filter')
        self.assertEqual(self.request('/v1/messages',{'model':'local-a','messages':[{'role':'user','content':'hi'}],'max_tokens':4},extra={'anthropic-version':'2023-06-01'})[2]['stop_reason'],'refusal')
        self.plane.mode='bad_vector';self.assertEqual(self.request('/v1/embeddings',{'model':'local-a','input':'x'})[0],502)
        self.plane.mode='ok';closed=self.plane.closed
        r=self.protocol.handle('POST','/v1/chat/completions',{'Idempotency-Key':'disconnect'},self.chat(stream=True),('tenant','alpha'))
        self.assertEqual(r.status,200);r.stream.close();self.assertEqual(self.plane.closed,closed+1);r.stream.close();self.assertEqual(self.plane.closed,closed+1)


class GatewayIntegration(unittest.TestCase):
    """Existing production gateway routing/auth, fixture serving engine only."""
    def test_real_hub_gateway_auth_protocol_and_collision(self):
        import hashlib
        from gateway import create_server
        from hub import Hub,Policy,WorkerPolicy
        h=Hub(':memory:',{n:Policy(1,8,1000000,1000,('matmul',)) for n in ('alpha','beta')},{'w':WorkerPolicy('n','demo-cpu-w','matmul',1000000,1)})
        self.addCleanup(h.close)
        keys={hashlib.sha256(k.encode()).digest():v for k,v in {'alpha-token':('tenant','alpha'),'beta-token':('tenant','beta'),'read-token':('tenant_read','alpha'),'worker-token':('worker','w')}.items()}
        p=FixturePlane();srv=create_server(h,keys,'127.0.0.1',0,serving=p);t=threading.Thread(target=srv.serve_forever,daemon=True);t.start();self.addCleanup(srv.server_close);self.addCleanup(t.join);self.addCleanup(srv.shutdown)
        def call(path,body=None,headers=None):
            c=http.client.HTTPConnection('127.0.0.1',srv.server_port,timeout=5);base={'Idempotency-Key':'hub-fixture'}
            if body is not None:base['Content-Type']='application/json'
            base.update(headers or {})
            try:
                c.request('POST' if body is not None else 'GET',path,json.dumps(body).encode() if body is not None else None,base);r=c.getresponse();return r.status,r.read().decode(),r.getheader('Content-Type')
            finally:c.close()
        anthropic={'model':'local-a','messages':[{'role':'user','content':'hello'}],'max_tokens':8}
        keys={'x-api-key':'alpha-token','anthropic-version':'2023-06-01'}
        code,raw,_=call('/v1/messages',anthropic,keys);self.assertEqual(code,200);self.assertEqual(json.loads(raw)['type'],'message')
        self.assertEqual(call('/v1/messages',anthropic,{**keys,'Authorization':'Bearer alpha-token'})[0],401)
        self.assertEqual(call('/v1/messages',anthropic,{**keys,'X-GPU-Fabric-Identity':'oauth2'})[0],401)
        self.assertEqual(call('/v1/models',headers={'x-api-key':'alpha-token'})[0],401)
        self.assertEqual(call('/v1/messages',anthropic,{'Authorization':'Bearer beta-token','anthropic-version':'2023-06-01'})[0],404)
        self.assertEqual(call('/v1/messages',anthropic,{'Authorization':'Bearer read-token','anthropic-version':'2023-06-01'})[0],403)
        self.assertEqual(call('/v1/models',headers={'Authorization':'Bearer worker-token'})[0],403)
        stream={'model':'local-a','messages':[{'role':'user','content':'hi'}],'stream':True,'stream_options':{'include_usage':True}}
        code,raw,ctype=call('/v1/chat/completions',stream,{'Authorization':'Bearer alpha-token'});self.assertEqual(code,200);self.assertTrue(ctype.startswith('text/event-stream'));self.assertTrue(raw.endswith('data: [DONE]\n\n'));self.assertIn('"total_tokens":9',raw);self.assertEqual(p.closed,1)
        # The real Hub gateway also enforces opt-in vision capabilities,
        # not just the standalone adapter transport fixture.
        uri=LocalHttp.png_uri();vision={'model':'local-a','messages':[{'role':'user','content':[{'type':'text','text':'look'},{'type':'image_url','image_url':{'url':uri}}]}]}
        count=len(p.calls);auth={'Authorization':'Bearer alpha-token'}
        self.assertEqual(call('/v1/chat/completions',vision,auth)[0],404);self.assertEqual(len(p.calls),count)
        p.vision=True;self.assertEqual(call('/v1/chat/completions',vision,auth)[0],200);self.assertEqual(p.calls[-1][2]['input'],vision['messages'])
        remote={'model':'local-a','messages':[{'role':'user','content':[{'type':'image_url','image_url':{'url':'http://169.254.169.254/latest/meta-data/'}}]}]}
        self.assertEqual(call('/v1/chat/completions',remote,auth)[0],400);self.assertEqual(len(p.calls),count+1)
        # Duplicate x-api-key header rejected by the actual HTTP parser.
        conn=http.client.HTTPConnection('127.0.0.1',srv.server_port,timeout=5);data=json.dumps(anthropic).encode()
        try:
            conn.putrequest('POST','/v1/messages');conn.putheader('x-api-key','alpha-token');conn.putheader('X-API-Key','alpha-token');conn.putheader('anthropic-version','2023-06-01');conn.putheader('Idempotency-Key','dup');conn.putheader('Content-Type','application/json');conn.putheader('Content-Length',str(len(data)));conn.endheaders(data);r=conn.getresponse();self.assertEqual(r.status,401);r.read()
        finally:conn.close()

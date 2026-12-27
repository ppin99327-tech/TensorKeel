"""Bounded OpenAI/Anthropic protocol adapter for local ServingPlane.

No external API forwarding, credential handling, retry, model substitution or
usage estimates. Gateway supplies an already-authenticated Hub tenant principal.
"""
from dataclasses import dataclass
import json
import math
import re
from serving_engines import validate_inline_image,VISION_MAX_IMAGES,VISION_MAX_BODY

MODEL_ID=re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}')
REQUEST_ID=re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}')
MAX_BODY=VISION_MAX_BODY  # includes bounded inline PNG; legacy text limits unchanged
MAX_TEXT=64*1024
MAX_OUTPUT=256*1024
MAX_ITEMS=64
MAX_EVENTS=8192
MAX_TOKENS=4096
ROUTES={('GET','/v1/models'):None,('POST','/v1/chat/completions'):'chat',('POST','/v1/completions'):'completion',('POST','/v1/embeddings'):'embedding',('POST','/v1/rerank'):'rerank',('POST','/v1/messages'):'chat'}
CAPABILITIES={'chat','completion','embedding','rerank','anthropic_stream','vision'}
_ERRORS={
    400:('invalid_request_error','Invalid or unsupported request parameter.'),
    401:('authentication_error','Authentication required.'),
    403:('permission_error','Tenant role does not permit this operation.'),
    404:('not_found_error','Requested model or operation is not available.'),
    409:('conflict_error','Request identifier already used or execution is uncertain; inspect the existing request.'),
    413:('invalid_request_error','Request exceeds the configured size limit.'),
    415:('invalid_request_error','JSON content type required.'),
    429:('rate_limit_error','Quota or capacity limit reached.'),
    500:('api_error','Serving request could not be completed.'),
    502:('api_error','Serving result unavailable or invalid; execution may be uncertain.'),
    503:('overloaded_error','Serving capacity unavailable.'),
    504:('api_error','Serving deadline reached; execution may be uncertain.'),
}
_CODES={'invalid_request','unsupported_parameter','model_not_found','unsupported_operation','authentication_required','permission_denied','idempotency_conflict','rate_limit','quota_exceeded','capacity_unavailable','execution_uncertain','backend_error','invalid_backend_result','deadline_exceeded','request_too_large','unsupported_stream','bad_content_type'}


class ProtocolError(ValueError):
    def __init__(self,status,code,message=None):
        super().__init__(message or _ERRORS.get(status,_ERRORS[502])[1]);self.status=status;self.code=code;self.message=message

ServingError=ProtocolError


def _error(path,exc,internal=False):
    # The plane/backend may raise a typed operational error. Never forward its
    # arbitrary message, endpoint, stack, body or any user content to callers.
    status=getattr(exc,'status',502);code=getattr(exc,'code','backend_error')
    if type(status) is not int or status not in _ERRORS:status=502
    if type(code) is not str or code not in _CODES:code={401:'authentication_required',403:'permission_denied',404:'model_not_found',409:'idempotency_conflict',413:'request_too_large',415:'bad_content_type',429:'rate_limit',503:'capacity_unavailable',504:'deadline_exceeded'}.get(status,'backend_error' if status>=500 else 'invalid_request')
    kind,message=_ERRORS[status]
    if internal and isinstance(exc,ProtocolError) and exc.message:message=exc.message
    if path=='/v1/messages':return status,{'type':'error','error':{'type':{409:'invalid_request_error',413:'request_too_large'}.get(status,kind),'message':message}}
    return status,{'error':{'message':message,'type':kind,'param':None,'code':code}}


def _invalid(message='Invalid or unsupported request parameter.',code='invalid_request'):
    raise ProtocolError(400,code,message)


def _backend():raise ProtocolError(502,'invalid_backend_result')


def _headers(headers,name):
    if hasattr(headers,'get_all'):return headers.get_all(name,[]) or []
    if not hasattr(headers,'items'):return []
    found=[]
    for k,v in headers.items():
        if isinstance(k,str) and k.lower()==name.lower():found.extend(v if isinstance(v,(list,tuple)) else [v])
    return found


def _text(value,limit=MAX_TEXT,empty=False):
    if type(value) is not str:_invalid('Only plain-text input is supported.','unsupported_parameter')
    try:n=len(value.encode('utf-8'))
    except UnicodeError:_invalid('Invalid Unicode text.')
    if n>limit or not empty and n<1:_invalid('Text length outside supported bounds.')
    return value


def _keys(body,allowed,required=()):
    if type(body) is not dict or not set(required)<=set(body) or set(body)-set(allowed):
        _invalid('Request contains missing or unsupported fields.','unsupported_parameter')


def _size(body):
    try:raw=json.dumps(body,allow_nan=False,ensure_ascii=False,separators=(',',':')).encode('utf-8')
    except (TypeError,ValueError,OverflowError,UnicodeError,RecursionError):_invalid('Invalid JSON request.')
    if len(raw)>MAX_BODY:raise ProtocolError(413,'request_too_large')


def _int(value,lower,upper):
    if type(value) is not int or not lower<=value<=upper:_invalid('Integer parameter outside supported bounds.')
    return value


def _num(value,lower,upper):
    if type(value) not in (int,float) or not lower<=value<=upper or not math.isfinite(value):_invalid('Numeric parameter outside supported bounds.')
    return value


def _bool(value):
    if type(value) is not bool:_invalid('Expected a boolean parameter.')
    return value


def _blocks(value):
    if isinstance(value,str):return _text(value)
    if type(value) is not list or not 1<=len(value)<=MAX_ITEMS:_invalid('Only text content blocks are supported.','unsupported_parameter')
    parts=[]
    for block in value:
        _keys(block,{'type','text'},{'type','text'})
        if block['type']!='text':_invalid('Only text content blocks are supported.','unsupported_parameter')
        parts.append(_text(block['text']))
    return _text(''.join(parts))


def _open_content(value,role):
    if type(value) is str:
        return _text(value),len(value.encode('utf-8')),0
    if type(value) is not list or not 1<=len(value)<=MAX_ITEMS:_invalid('Expected text or bounded inline PNG content blocks.','unsupported_parameter')
    normalized=[];text_bytes=0;images=0
    for block in value:
        if type(block) is not dict:_invalid('Invalid chat content block.')
        kind=block.get('type')
        if kind=='text':
            _keys(block,{'type','text'},{'type','text'});txt=_text(block['text']);text_bytes+=len(txt.encode('utf-8'))
            normalized.append({'type':'text','text':txt})
        elif kind=='image_url':
            # Only user content, only actual validated inline bytes. Never
            # accept a URL that would resolve over the network or filesystem.
            if role!='user':_invalid('Inline images are supported only in user messages.','unsupported_parameter')
            _keys(block,{'type','image_url'},{'type','image_url'});image=block['image_url'];_keys(image,{'url'},{'url'})
            try:uri=validate_inline_image(image['url'])
            except (ValueError,TypeError,UnicodeError,OverflowError):_invalid('Only bounded validated inline PNG data URIs are supported.','unsupported_parameter')
            images+=1
            if images>VISION_MAX_IMAGES:_invalid('Inline image count exceeds supported bound.')
            normalized.append({'type':'image_url','image_url':{'url':uri}})
        else:_invalid('Only text and bounded inline PNG content blocks are supported.','unsupported_parameter')
    if text_bytes>MAX_TEXT:_invalid('Conversation exceeds supported text budget.')
    # Ordinary text arrays continue to work on plain-text replicas. Mixed
    # blocks retain their sequence and exact safe URI for vision routing.
    return (normalized if images else _text(''.join(x['text'] for x in normalized))),text_bytes,images


def _messages(value,anthropic=False,system=None):
    if type(value) is not list or not 1<=len(value)<=MAX_ITEMS:_invalid('Messages must be a bounded nonempty conversation.')
    out=[];text_bytes=0;images=0
    if system is not None:
        content=_blocks(system);out.append({'role':'system','content':content});text_bytes+=len(content.encode('utf-8'))
    for m in value:
        _keys(m,{'role','content'},{'role','content'})
        roles=('user','assistant') if anthropic else ('system','user','assistant')
        if m['role'] not in roles:_invalid('Unsupported message role.','unsupported_parameter')
        if anthropic:
            content=_blocks(m['content']);text_bytes+=len(content.encode('utf-8'))
        else:
            content,n,count=_open_content(m['content'],m['role']);text_bytes+=n;images+=count
            if images:
                if images>VISION_MAX_IMAGES:_invalid('Inline image count exceeds supported bound.')
        out.append({'role':m['role'],'content':content})
    if text_bytes>MAX_TEXT:_invalid('Conversation exceeds supported text budget.')
    return out


def _has_vision(normalized):
    return normalized['operation']=='chat' and any(type(m['content']) is list for m in normalized['input'])


def _stop(value):
    stops=[value] if type(value) is str else value
    if type(stops) is not list or not 1<=len(stops)<=4:_invalid('Expected one to four stop sequences.')
    return [_text(s,128) for s in stops]


def normalize(path,body):
    _size(body)
    if type(body) is not dict:_invalid('Expected a JSON object.')
    model=body.get('model')
    if type(model) is not str or not MODEL_ID.fullmatch(model):_invalid('Expected a configured model alias, not a URL or path.')
    op=ROUTES.get(('POST',path));anthropic=path=='/v1/messages'
    normalized={'model':model,'operation':op,'stream':False};include_usage=False
    if op in ('chat','completion'):
        inp='messages' if op=='chat' else 'prompt'
        if anthropic:
            allowed={'model','messages','system','max_tokens','temperature','top_p','stream'}
            _keys(body,allowed,{'model','messages','max_tokens'})
            if 'system' in body and body['system'] is None:_invalid('System content must be text.')
            normalized['input']=_messages(body['messages'],True,body.get('system'))
            normalized['max_tokens']=_int(body['max_tokens'],1,MAX_TOKENS)
        else:
            allowed={'model',inp,'max_tokens','temperature','top_p','stream','stream_options','stop','n'}
            if op=='chat':allowed.add('max_completion_tokens')
            _keys(body,allowed,{'model',inp})
            if 'n' in body and _int(body['n'],1,1)!=1:_invalid('Only one result is supported.')
            if 'max_tokens' in body and 'max_completion_tokens' in body:_invalid('Specify only one output-token limit.')
            normalized['max_tokens']=_int(body.get('max_completion_tokens',body.get('max_tokens',256)),1,MAX_TOKENS)
            normalized['input']=_messages(body[inp]) if op=='chat' else _text(body[inp])
            if 'stop' in body:normalized['stop']=_stop(body['stop'])
        normalized['stream']=_bool(body.get('stream',False))
        if 'temperature' in body:normalized['temperature']=_num(body['temperature'],0,1 if anthropic else 2)
        if 'top_p' in body:normalized['top_p']=_num(body['top_p'],0.000001,1)
        if 'stream_options' in body:
            if not normalized['stream']:_invalid('stream_options requires stream=true.')
            _keys(body['stream_options'],{'include_usage'})
            include_usage=_bool(body['stream_options'].get('include_usage',False))
    elif op=='embedding':
        _keys(body,{'model','input','encoding_format'},{'model','input'})
        if body.get('encoding_format','float')!='float':_invalid('Only float embeddings are supported.','unsupported_parameter')
        inputs=[body['input']] if type(body['input']) is str else body['input']
        if type(inputs) is not list or not 1<=len(inputs)<=32:_invalid('Embedding input must be text or a list of up to 32 texts.')
        normalized['input']=[_text(x) for x in inputs]
        if sum(len(x.encode('utf-8')) for x in normalized['input'])>MAX_TEXT:_invalid('Embedding texts exceed supported budget.')
    elif op=='rerank':
        _keys(body,{'model','query','documents','top_n'},{'model','query','documents'})
        docs=body['documents']
        if type(docs) is not list or not 1<=len(docs)<=MAX_ITEMS:_invalid('Rerank requires a bounded list of texts.')
        query=_text(body['query']);docs=[_text(x) for x in docs]
        if len(query.encode('utf-8'))+sum(len(x.encode('utf-8')) for x in docs)>MAX_TEXT:_invalid('Rerank texts exceed supported budget.')
        normalized['input']={'query':query,'documents':docs,'top_n':_int(body.get('top_n',len(docs)),1,len(docs))}
    else:_invalid()
    return normalized,include_usage


def _identity(value,model):
    if type(value) is not dict or type(value.get('id')) is not str or not REQUEST_ID.fullmatch(value['id']) or value.get('model')!=model or type(value.get('created')) is not int or not 0<=value['created']<=2**53:_backend()
    return value['id'],value['created']


def _usage(value):
    if type(value) is not dict or not {'input_tokens','output_tokens'}<=set(value):_backend()
    a,b=value['input_tokens'],value['output_tokens']
    if type(a) is not int or type(b) is not int or not 0<=a<=2**31-1 or not 0<=b<=2**31-1:_backend()
    return {'input_tokens':a,'output_tokens':b}


def _out_text(value):
    if type(value) is not str:_backend()
    try:n=len(value.encode('utf-8'))
    except UnicodeError:_backend()
    if n>MAX_OUTPUT:_backend()
    return value


def _result(value,normalized):
    op=normalized['operation'];rid,created=_identity(value,normalized['model']);usage=_usage(value.get('usage'))
    result={'id':rid,'model':normalized['model'],'created':created,'usage':usage}
    if op in ('chat','completion'):
        reason=value.get('finish_reason')
        if reason not in ('stop','length','content_filter') or usage['output_tokens']>normalized['max_tokens']:_backend()
        return {**result,'text':_out_text(value.get('text')),'finish_reason':reason}
    if usage['output_tokens']!=0:_backend()
    if op=='embedding':
        vectors=value.get('embeddings')
        if type(vectors) is not list or len(vectors)!=len(normalized['input']):_backend()
        width=None
        for row in vectors:
            if type(row) is not list or not 1<=len(row)<=8192 or width is not None and len(row)!=width:_backend()
            width=len(row)
            for x in row:
                if type(x) not in (float,int) or not -1e100<=x<=1e100 or not math.isfinite(x):_backend()
        if len(vectors)*width>32*8192:_backend()
        return {**result,'embeddings':vectors}
    rows=value.get('results');query=normalized['input']
    if type(rows) is not list or len(rows)!=query['top_n']:_backend()
    seen=set();out=[]
    for x in rows:
        if type(x) is not dict or set(x)!={'index','relevance_score'}:_backend()
        i,s=x['index'],x['relevance_score']
        if type(i) is not int or not 0<=i<len(query['documents']) or i in seen or type(s) not in (int,float) or not -1e100<=s<=1e100 or not math.isfinite(s):_backend()
        seen.add(i);out.append(x)
    return {**result,'results':sorted(out,key=lambda x:(-x['relevance_score'],x['index']))}


def _open_usage(usage):
    return {'prompt_tokens':usage['input_tokens'],'completion_tokens':usage['output_tokens'],'total_tokens':usage['input_tokens']+usage['output_tokens']}


def _id(path,id):return ('msg_' if path=='/v1/messages' else 'chatcmpl-' if path=='/v1/chat/completions' else 'cmpl-')+id


def _anthropic_reason(reason):return {'stop':'end_turn','length':'max_tokens','content_filter':'refusal'}[reason]


def _wire(path,r):
    if path=='/v1/messages':return {'id':_id(path,r['id']),'type':'message','role':'assistant','model':r['model'],'content':[{'type':'text','text':r['text']}],'stop_reason':_anthropic_reason(r['finish_reason']),'stop_sequence':None,'usage':r['usage']}
    if path=='/v1/embeddings':return {'object':'list','data':[{'object':'embedding','embedding':v,'index':i} for i,v in enumerate(r['embeddings'])],'model':r['model'],'usage':{'prompt_tokens':r['usage']['input_tokens'],'total_tokens':r['usage']['input_tokens']}}
    if path=='/v1/rerank':return {'id':r['id'],'model':r['model'],'results':r['results'],'usage':r['usage']}
    chat=path=='/v1/chat/completions'
    return {'id':_id(path,r['id']),'object':'chat.completion' if chat else 'text_completion','created':r['created'],'model':r['model'],'choices':[{'index':0,**({'message':{'role':'assistant','content':r['text']}} if chat else {'text':r['text']}),'finish_reason':r['finish_reason'],'logprobs':None}],'usage':_open_usage(r['usage'])}


def _sse(data,event=None):return ((f'event: {event}\n' if event else '')+'data: '+json.dumps(data,ensure_ascii=False,allow_nan=False,separators=(',',':'))+'\n\n').encode('utf-8')


def _start(value,normalized,anthropic):
    rid,created=_identity(value,normalized['model']);tokens=value.get('input_tokens')
    if value.get('type')!='start' or 'input_tokens' not in value or tokens is not None and (type(tokens) is not int or not 0<=tokens<=2**31-1) or anthropic and tokens is None:_backend()
    return {'id':rid,'model':normalized['model'],'created':created,'input_tokens':tokens}


def _frames(path,source,start,normalized,include_usage):
    anthropic=path=='/v1/messages';chat=path=='/v1/chat/completions';rid=_id(path,start['id']);parts=[];size=0;count=0
    def chunk(delta=None,finish=None,usage=None):
        choice={'index':0,'finish_reason':finish,'logprobs':None,**({'delta':delta or {}} if chat else {'text':(delta or {}).get('content','')})}
        v={'id':rid,'object':'chat.completion.chunk' if chat else 'text_completion','created':start['created'],'model':start['model'],'choices':[] if usage else [choice]}
        if include_usage:v['usage']=_open_usage(usage) if usage else None
        return _sse(v)
    def event(kind,**fields):return _sse({'type':kind,**fields},kind)
    try:
        if anthropic:
            yield event('message_start',message={'id':rid,'type':'message','role':'assistant','model':start['model'],'content':[],'stop_reason':None,'stop_sequence':None,'usage':{'input_tokens':start['input_tokens'],'output_tokens':0}})
            yield event('content_block_start',index=0,content_block={'type':'text','text':''})
        elif chat:yield chunk({'role':'assistant','content':''})
        for raw in source:
            count+=1
            if count>MAX_EVENTS or type(raw) is not dict:_backend()
            if raw.get('type')=='delta':
                text=_out_text(raw.get('text'));size+=len(text.encode('utf-8'))
                if size>MAX_OUTPUT:_backend()
                parts.append(text)
                if text:yield event('content_block_delta',index=0,delta={'type':'text_delta','text':text}) if anthropic else chunk({'content':text})
            elif raw.get('type')=='done':
                result=_result(raw.get('result'),normalized)
                if result['id']!=start['id'] or result['created']!=start['created'] or result['text']!=''.join(parts) or start['input_tokens'] is not None and result['usage']['input_tokens']!=start['input_tokens']:_backend()
                # Reject extra events after a terminal (no second finish). Plane
                # is required to close promptly once authoritative usage is returned.
                sentinel=object()
                if next(source,sentinel) is not sentinel:_backend()
                if anthropic:
                    yield event('content_block_stop',index=0)
                    yield event('message_delta',delta={'stop_reason':_anthropic_reason(result['finish_reason']),'stop_sequence':None},usage={'output_tokens':result['usage']['output_tokens']})
                    yield event('message_stop')
                else:
                    yield chunk(finish=result['finish_reason'])
                    if include_usage:yield chunk(usage=result['usage'])
                    yield b'data: [DONE]\n\n'
                return
            else:_backend()
        _backend()
    except Exception as exc:
        _,body=_error(path,exc)
        yield _sse(body,'error' if anthropic else None)
        # No success sentinel or fabricated usage for an ambiguous termination.


class ManagedStream:
    """Own backend iterator even if HTTP disconnect occurs before first frame."""
    def __init__(self,source,frames):self.source=source;self.frames=frames;self.closed=False
    def __iter__(self):return self
    def __next__(self):
        if self.closed:raise StopIteration
        try:return next(self.frames)
        except BaseException:self.close();raise
    def close(self):
        if self.closed:return
        self.closed=True
        try:self.frames.close()
        finally:
            close=getattr(self.source,'close',None)
            if close:close()


@dataclass(frozen=True)
class ProtocolResponse:
    status:int
    content_type:str='application/json'
    body:dict|None=None
    stream:ManagedStream|None=None


class ServingProtocol:
    def __init__(self,plane):self.plane=plane
    @staticmethod
    def error(path,exc,internal=False):
        status,body=_error(path,exc,internal);return ProtocolResponse(status,body=body)
    def _models(self,tenant):
        entries=self.plane.models(tenant)
        if type(entries) is not list or len(entries)>1024:_backend()
        out={}
        for model in entries:
            if type(model) is not dict or type(model.get('id')) is not str or not MODEL_ID.fullmatch(model['id']) or model['id'] in out:_backend()
            caps=model.get('capabilities')
            if type(caps) not in (tuple,list) or not caps or any(type(c) is not str or c not in CAPABILITIES for c in caps) or len(set(caps))!=len(caps):_backend()
            if ('anthropic_stream' in caps or 'vision' in caps) and 'chat' not in caps:_backend()
            created=model.get('created',0)
            if type(created) is not int or not 0<=created<=2**53:_backend()
            out[model['id']]=(set(caps),created)
        return out
    def handle(self,method,path,headers,body,principal):
        try:
            if (method,path) not in ROUTES:raise ProtocolError(404,'model_not_found')
            if not principal:raise ProtocolError(401,'authentication_required')
            role,tenant=principal[:2]
            allowed=('tenant','tenant_read') if method=='GET' else ('tenant','tenant_submit')
            if role not in allowed:raise ProtocolError(403,'permission_denied')
            if type(tenant) is not str or not tenant:raise ProtocolError(401,'authentication_required')
            if method=='POST':
                if path=='/v1/messages':
                    if _headers(headers,'anthropic-version')!=['2023-06-01'] or _headers(headers,'anthropic-beta'):_invalid('Only anthropic-version 2023-06-01 without beta extensions is supported.','unsupported_parameter')
                idem=_headers(headers,'Idempotency-Key')
                if len(idem)!=1 or type(idem[0]) is not str or not REQUEST_ID.fullmatch(idem[0]):_invalid('Exactly one bounded Idempotency-Key is required.')
                normalized,include_usage=normalize(path,body)
        except ProtocolError as exc:return self.error(path,exc,True)
        except Exception as exc:return self.error(path,exc)
        try:
            models=self._models(tenant)
            if method=='GET':return ProtocolResponse(200,body={'object':'list','data':[{'id':n,'object':'model','created':v[1],'owned_by':'gpu-fabric','capabilities':sorted(v[0])} for n,v in sorted(models.items())]})
            model=models.get(normalized['model'])
            if not model or normalized['operation'] not in model[0]:raise ProtocolError(404,'model_not_found')
            if _has_vision(normalized):
                if path!='/v1/chat/completions' or 'vision' not in model[0]:raise ProtocolError(404,'model_not_found')
                if normalized['stream']:return self.error(path,ProtocolError(400,'unsupported_stream','Inline vision streaming is not supported; use stream=false.'),True)
            if normalized['stream'] and path=='/v1/messages' and 'anthropic_stream' not in model[0]:return self.error(path,ProtocolError(400,'unsupported_stream','Anthropic streaming requires authoritative input-token accounting at stream start; use stream=false.'),True)
            if not normalized['stream']:
                result=_result(self.plane.invoke(tenant,normalized,idem[0]),normalized);return ProtocolResponse(200,body=_wire(path,result))
            source=iter(self.plane.stream(tenant,normalized,idem[0]))
            try:start=_start(next(source),normalized,path=='/v1/messages')
            except BaseException:
                close=getattr(source,'close',None)
                if close:close()
                raise
            return ProtocolResponse(200,'text/event-stream',stream=ManagedStream(source,_frames(path,source,start,normalized,include_usage)))
        except Exception as exc:return self.error(path,exc)

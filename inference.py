"""Opt-in application inference backend; one private whole-GPU vLLM engine per service.
No raw CUDA RPC, virtual device, transparent memory swap, or GPU process interception.
"""
import json, urllib.request, concurrent.futures, math,time
from broker import BrokerError
from kv import parse_metrics
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
class VLLMBackend:
    name="local-vllm-application"
    def __init__(self,model,tokenizer_path,kv_bytes_per_token,max_context=4096,endpoint="http://127.0.0.1:8000",tokenize=None,transport=None,stream_transport=None):
        if not model or type(kv_bytes_per_token) is not int or kv_bytes_per_token<=0 or not 128<=max_context<=16384:raise ValueError("fixed model, profiled KV memory estimate and max context required")
        if endpoint!="http://127.0.0.1:8000" and not transport:raise ValueError("only private loopback engine is allowed")
        self.model=model;self.kv=kv_bytes_per_token;self.max_context=max_context;self.endpoint=endpoint
        if tokenize is None:
            from transformers import AutoTokenizer
            tokenizer=AutoTokenizer.from_pretrained(tokenizer_path,local_files_only=True,trust_remote_code=False)
            tokenize=lambda s:tokenizer.encode(s,add_special_tokens=False)
        self.tokenize=tokenize;self.transport=transport or self._http;self.stream_transport=stream_transport or self._stream_http;self.opener=urllib.request.build_opener(NoRedirect())
    def describe(self,p):
        if not isinstance(p,dict) or not {"op","prompt","max_tokens"}<=set(p)<={"op","prompt","max_tokens","stream"} or p["op"]!="generate":raise BrokerError("supported operation: generate")
        if "stream" in p and type(p["stream"]) is not bool:raise BrokerError("stream must be boolean")
        if not isinstance(p["prompt"],str) or not 1<=len(p["prompt"].encode("utf-8"))<=65536 or type(p["max_tokens"]) is not int or not 1<=p["max_tokens"]<=1024:raise BrokerError("prompt or output length invalid")
        ids=self.tokenize(p["prompt"])
        if not isinstance(ids,list) or not ids or len(ids)+p["max_tokens"]>self.max_context:raise BrokerError("model context budget exceeded")
        tokens=len(ids)+p["max_tokens"]
        return f"generate-in{math.ceil(len(ids)/128)*128}-out{p['max_tokens']}-stream{int(p.get('stream',False))}",tokens*self.kv+65536,max(1,math.ceil(tokens/64))
    def _http(self,body):
        req=urllib.request.Request(self.endpoint+"/v1/completions",data=json.dumps(body).encode(),headers={"Content-Type":"application/json"},method="POST")
        with self.opener.open(req,timeout=120) as r:return json.loads(r.read(2*1024*1024))
    def cache_report(self):
        try:
            with self.opener.open(self.endpoint+"/metrics",timeout=2) as response:raw=response.read(1024*1024+1)
            return parse_metrics(raw.decode("utf-8"))
        except (OSError,ValueError,RuntimeError):return None
    def ready(self):
        try:
            with self.opener.open(self.endpoint+"/health",timeout=2) as r:return r.status==200
        except Exception:return False
    def one(self,p):
        ids=self.tokenize(p["prompt"])
        # Explicit token IDs keep admitted length and engine input identical; same model/version assumed.
        start=time.monotonic()
        v=self.transport({"model":self.model,"prompt":ids,"max_tokens":p["max_tokens"],"temperature":0,"n":1,"stream":False})
        if not isinstance(v.get("choices"),list) or len(v["choices"])!=1 or not isinstance(v["choices"][0].get("text"),str):raise RuntimeError("invalid completion result")
        return {"text":v["choices"][0]["text"],"finish_reason":v["choices"][0].get("finish_reason"),"usage":v.get("usage",{}),"timing":{"wall_s":time.monotonic()-start,"ttft_s":None}}
    def _stream_http(self,body):
        req=urllib.request.Request(self.endpoint+"/v1/completions",data=json.dumps(body).encode(),headers={"Content-Type":"application/json","Accept":"text/event-stream"},method="POST")
        with self.opener.open(req,timeout=120) as r:
            if not r.headers.get("Content-Type","").startswith("text/event-stream"):raise RuntimeError("model did not return SSE")
            total=0
            while True:
                line=r.readline(131073)
                if not line:break
                total+=len(line)
                if len(line)>131072 or total>4*1024*1024:raise RuntimeError("bounded model stream exceeded")
                if line.startswith(b"data:"):yield line[5:].strip().decode("utf-8")
    def stream_one(self,p,emit):
        ids=self.tokenize(p["prompt"]);start=time.monotonic();first=None;output=[];size=0;done=False;usage={};reason=None
        body={"model":self.model,"prompt":ids,"max_tokens":p["max_tokens"],"temperature":0,"n":1,"stream":True,"stream_options":{"include_usage":True}}
        for raw in self.stream_transport(body):
            if raw=="[DONE]":done=True;break
            value=json.loads(raw) if isinstance(raw,str) else raw
            if not isinstance(value,dict) or value.get("error"):raise RuntimeError("model stream error")
            if isinstance(value.get("usage"),dict):usage=value["usage"]
            choices=value.get("choices",[])
            if not isinstance(choices,list) or len(choices)>1:raise RuntimeError("invalid streaming choices")
            if not choices:continue
            c=choices[0];text=c.get("text","")
            if not isinstance(text,str):raise RuntimeError("invalid stream delta")
            if text:
                if first is None:first=time.monotonic()-start
                size+=len(text.encode("utf-8"))
                if size>256*1024:raise RuntimeError("stream result too large")
                output.append(text)
                # Split oversized chunks safely by Unicode character boundaries.
                for i in range(0,len(text),1024):emit(text[i:i+1024])
            if c.get("finish_reason") is not None:reason=c["finish_reason"]
        if not done:raise RuntimeError("incomplete SSE; do not report success")
        return {"text":"".join(output),"finish_reason":reason,"usage":usage,"timing":{"wall_s":time.monotonic()-start,"ttft_s":first}}
    def batch_with_events(self,payloads,emit):
        def run(arg):
            i,p=arg
            try:
                if p.get("stream"):return self.stream_one(p,lambda text:emit(i,text))
                return self.one(p)
            except Exception as e:return e
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16,len(payloads))) as e:return list(e.map(run,enumerate(payloads)))
    def batch(self,payloads):
        # Bounded independent requests; vLLM handles execution microbatching inside trusted engine.
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16,len(payloads))) as e:return list(e.map(self.one,payloads))

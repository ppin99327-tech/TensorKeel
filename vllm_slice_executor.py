"""Experimental independent reviewed vLLM engines on one trusted physical card.

One Engine instance per tenant slice; private Unix HTTP socket and owned process
group, fixed model/weights, explicit KV pool and static model/workspace estimates.
No MPS/MIG, hooks, cross-slice cache/tensor sharing, or hard GPU-memory isolation.
"""
import argparse
import concurrent.futures
import hashlib
import http.client
import json
import os
from pathlib import Path
from dataclasses import dataclass
from types import MappingProxyType
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time

from inference import VLLMBackend
from model_manifest import verify,digest
from software_slices import parse_layout,group_jobs,MIB
from slice_executor import idle_device
from telemetry import discover

ROOT=Path(__file__).resolve().parent
MAX_WIRE=2*1024*1024


class ModelSliceError(RuntimeError):pass


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self,path,timeout):
        super().__init__("localhost",timeout=timeout);self.path=str(path)
    def connect(self):
        self.sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout);self.sock.connect(self.path)


def request(path,method,url,deadline,body=None,fixture=False):
    if url not in ("/health","/v1/models","/v1/completions"):raise ValueError("private engine route rejected")
    left=deadline-time.monotonic()
    if left<=0:raise TimeoutError("model slice deadline")
    if fixture:
        # Only dependency-injected CPU test fixtures use a private loopback
        # port marker. Never fall back from Unix socket in CUDA mode.
        port=int(Path(path).read_text())
        if not 1<=port<=65535:raise ModelSliceError("invalid fixture loopback port")
        conn=http.client.HTTPConnection("127.0.0.1",port,timeout=min(left,120))
    else:conn=UnixHTTP(path,min(left,120))
    try:
        raw=json.dumps(body,allow_nan=False,separators=(",",":")).encode() if body is not None else None
        if raw is not None and len(raw)>MAX_WIRE:raise ModelSliceError("private engine request too large")
        conn.request(method,url,body=raw,headers={"Content-Type":"application/json"} if raw is not None else {})
        r=conn.getresponse()
        if r.status!=200:raise ModelSliceError("private engine request failed")
        payload=bytearray()
        # Bound response bytes and re-check elapsed time between chunks. The
        # local private engine remains trusted; this is not an external HTTP service.
        while True:
            left=deadline-time.monotonic()
            if left<=0:raise TimeoutError("model slice response deadline")
            if conn.sock is not None:conn.sock.settimeout(min(left,120))
            chunk=r.read1(min(65536,MAX_WIRE+1-len(payload)))
            if not chunk:break
            payload.extend(chunk)
            if len(payload)>MAX_WIRE:raise ModelSliceError("private engine result too large")
        if time.monotonic()>deadline:raise TimeoutError("model slice response deadline")
        return json.loads(payload) if payload and url!="/health" else {}
    finally:conn.close()


def engine_args(model,tokenizer,contract,slice,sock):
    """Reviewed flags only: fixed byte KV pool overrides utilization heuristic.
    Refuse unknown/incompatible engine versions at startup, no silent fallback.
    """
    return ["-m","vllm.entrypoints.openai.api_server",
            "--model",str(model),"--tokenizer",str(tokenizer),
            "--served-model-name","gf-"+slice.id,
            "--uds",str(sock),"--max-model-len",str(contract.max_context),
            "--tensor-parallel-size","1","--pipeline-parallel-size","1",
            "--kv-cache-memory-bytes",str(slice.kv_mib*MIB),
            "--max-num-seqs",str(slice.max_jobs),"--enforce-eager","--load-format","safetensors",
            "--disable-extensible-kv-cache","--disable-prefix-caching"]


def wrapper(parent,argv):
    """Owned process-group watchdog. Parent exits => kill our own group."""
    if os.getppid()!=parent:return 2
    engine=subprocess.Popen([sys.executable,*argv],stdin=subprocess.DEVNULL)
    def stop(*_):
        os.killpg(os.getpgrp(),signal.SIGKILL)
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    while os.getppid()==parent and engine.poll() is None:time.sleep(.2)
    # All children from this explicit group, including orphaned engine ranks,
    # must be stopped. This wrapper always runs with start_new_session=True.
    os.killpg(os.getpgrp(),signal.SIGKILL)
    return 2


class Instance:
    def __init__(self,parent,spec,path):
        self.parent=parent;self.spec=spec;self.path=Path(path);self.lock=threading.Lock()
        self.proc=None;self.state="cold";self.generation=0;self.last_used=0.;self.last_error=None;self.blocked=False
        self.alias="gf-"+spec.id
    def _stop(self,failed=False):
        p=self.proc
        if p is not None:
            if p.poll() is None:
                # Only a still-live leader's explicitly created group is
                # signalled. Never signal a group by a stale/reused PID.
                try:os.killpg(p.pid,signal.SIGTERM)
                except ProcessLookupError:pass
                try:p.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    try:os.killpg(p.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    try:p.wait(timeout=2)
                    except subprocess.TimeoutExpired:self.blocked=True
            # An already-dead leader could leave other ranks. Check group
            # existence, but never kill an unverified remaining group.
            if p.poll() is not None:
                until=time.monotonic()+1
                while True:
                    try:os.killpg(p.pid,0)
                    except ProcessLookupError:break
                    except PermissionError:self.blocked=True;break
                    if time.monotonic()>=until:self.blocked=True;break
                    time.sleep(.05)
        self.proc=p if p is not None and p.poll() is None else None
        if self.path.exists() or self.path.is_symlink():
            if self.path.is_symlink() or not (self.path.is_file() if self.parent.fixture_tcp else stat.S_ISSOCK(self.path.lstat().st_mode)):
                self.blocked=True
            elif not self.blocked:self.path.unlink()
        if self.blocked:
            self.state="blocked";self.last_error="process_group_unconfirmed"
        else:self.state="failed" if failed else "cold"
    def healthy(self,deadline):
        if self.proc is None or self.proc.poll() is not None:return False
        try:
            if not self.path.exists() or self.path.is_symlink() or not (self.path.is_file() if self.parent.fixture_tcp else stat.S_ISSOCK(self.path.lstat().st_mode)):return False
            request(self.path,"GET","/health",min(deadline,time.monotonic()+2),fixture=self.parent.fixture_tcp)
            r=request(self.path,"GET","/v1/models",min(deadline,time.monotonic()+2),fixture=self.parent.fixture_tcp)
            return [i.get("id") for i in r.get("data",[])]==[self.alias]
        except (OSError,ValueError,ModelSliceError,http.client.HTTPException):return False
    def ensure(self,deadline):
        if self.blocked:raise ModelSliceError("engine cleanup unconfirmed; operator intervention required")
        if self.healthy(deadline):return
        self._stop(failed=self.proc is not None)
        if self.blocked:raise ModelSliceError("engine cleanup unconfirmed; operator intervention required")
        left=deadline-time.monotonic()
        if left<=0 or not self.parent.start_lock.acquire(timeout=left):raise TimeoutError("bounded startup lock")
        try:
            self.state="starting";self.generation+=1;self.parent.before_start(self.spec)
            if time.monotonic()>=deadline:raise TimeoutError("startup deadline before launch")
            self.proc=self.parent.launch(self.spec,self.path)
            limit=min(deadline,time.monotonic()+self.parent.start_timeout)
            while time.monotonic()<limit:
                if self.proc.poll() is not None:raise ModelSliceError("model engine exited during startup")
                if self.healthy(limit):
                    self.parent.check_reserve();self.state="ready";self.last_used=time.monotonic();self.last_error=None;return
                time.sleep(.1)
            raise TimeoutError("model readiness deadline")
        except Exception:
            self.last_error="startup_failed";self._stop(failed=True);raise
        finally:self.parent.start_lock.release()
    def execute(self,items,deadline):
        with self.lock:
            try:
                self.ensure(deadline);self.parent.check_reserve();self.state="busy"
                runtime=self.parent.runtime_for(self.spec)
                backend=VLLMBackend(self.alias,"",runtime.contract.kv_bytes_per_token,runtime.contract.max_context,
                                    tokenize=runtime.tokenize,transport=lambda body:request(self.path,"POST","/v1/completions",deadline,body,fixture=self.parent.fixture_tcp))
                values=backend.batch([p for _,p in items])
                self.parent.check_reserve()
                if any(isinstance(v,Exception) for v in values):
                    self.last_error="engine_execution_failed";self._stop(failed=True)
                else:self.state="ready";self.last_used=time.monotonic()
                return values
            except Exception:
                if not self.blocked and self.last_error!="startup_failed":self.last_error="engine_execution_failed"
                self._stop(failed=True)
                return [ModelSliceError("owned model slice failed") for _ in items]


@dataclass(frozen=True)
class ProfileRuntime:
    contract:object
    model:Path
    manifest:Path
    tokenizer:Path
    tokenize:object
    estimator:VLLMBackend


class ModelSlices:
    def __init__(self,layout,physical,model=None,manifest=None,tokenizer=None,*,start_timeout=90,lease_timeout=240,idle_seconds=0,
                 fixture_launcher=None,fixture_tokenize=None,profile_configs=None,fixture_unix=False):
        self.layout=parse_layout(layout,"vllm");self.layout_digest=self.layout.digest
        if not 1<=start_timeout<=180 or not start_timeout<=lease_timeout<=240 or not 0<=idle_seconds<=3600:raise ValueError("invalid bounded lifecycle time")
        self.start_timeout=start_timeout;self.lease_timeout=lease_timeout;self.idle_seconds=idle_seconds
        self.fixture=fixture_launcher is not None
        if type(fixture_unix) is not bool or (fixture_unix and not self.fixture):raise ValueError("Unix fixture transport requires explicit test launcher")
        self.fixture_tcp=self.fixture and not fixture_unix;self.physical=physical;self.start_lock=threading.Lock();self.batch_lock=threading.Lock();self.closing=threading.Event()
        if self.fixture and not callable(fixture_launcher):raise ValueError("invalid explicit test fixture launcher")
        if not self.fixture and fixture_tokenize is not None:raise ValueError("fixture tokenizer requires fixture launcher")
        hetero=getattr(self.layout,"heterogeneous",False)
        if hetero:
            if any(v is not None for v in (model,manifest,tokenizer)) or type(profile_configs) is not dict or set(profile_configs)!=set(self.layout.profiles):
                raise ValueError("heterogeneous layout requires exact reviewed profile configurations, without legacy model arguments")
            if self.fixture and (type(fixture_tokenize) is not dict or set(fixture_tokenize)!=set(profile_configs) or not all(callable(v) for v in fixture_tokenize.values())):
                raise ValueError("explicit fixture tokenizer per reviewed profile required")
            configs=profile_configs
        else:
            if profile_configs is not None or any(v is None for v in (model,manifest,tokenizer)) or (self.fixture and not callable(fixture_tokenize)):
                raise ValueError("legacy layout requires one reviewed model/tokenizer and manifest")
            configs={"":{"model":model,"manifest":manifest,"tokenizer":tokenizer}}
        if not self.fixture:
            report=discover()
            if report["uuid"].lower()!=physical.lower() or report["total_mib"]!=self.layout.device_total_mib:raise ValueError("reviewed exclusive GPU mismatch")
            if any(k.startswith("CUDA_MPS_") for k in os.environ):raise ValueError("MPS configuration prohibited")
            idle_device(report)
        records={}
        for alias,cfg in configs.items():
            if type(cfg) is not dict or set(cfg)!={"model","manifest","tokenizer"} or any(not isinstance(cfg[k],(str,os.PathLike)) or not str(cfg[k]) for k in cfg):
                raise ValueError("exact reviewed model, manifest and tokenizer paths required")
            contract=self.layout.model_contract(alias) if hetero else self.layout.model_contract()
            m=Path(cfg["model"]).resolve();mf=Path(cfg["manifest"]).resolve();tokpath=Path(cfg["tokenizer"]).resolve()
            if not tokpath.is_relative_to(m) or tokpath.relative_to(m).as_posix()!=contract.tokenizer_subpath:raise ValueError("layout tokenizer contract mismatch")
            if self.fixture:
                tok=fixture_tokenize[alias] if hetero else fixture_tokenize
            else:
                if not m.is_dir() or not tokpath.is_dir() or mf.is_relative_to(m):raise ValueError("reviewed local model/tokenizer and external manifest required")
                self._check_mounts(m,tokpath)
                verify(m,mf,contract.model_manifest_sha256)
                if not list(m.rglob("*.safetensors")) or any(p.suffix.lower() in (".pt",".pth",".pickle",".pkl",".bin") for p in m.rglob("*") if p.is_file()):raise ValueError("model slices require reviewed safetensors-only weights")
                from transformers import AutoTokenizer
                tokenizer_impl=AutoTokenizer.from_pretrained(str(tokpath),local_files_only=True,trust_remote_code=False)
                # Multiple independent slices can share a profile, not an
                # engine. Serialize tokenizer calls within that profile so
                # a mutable tokenizer cannot race the budget calculation.
                tok_lock=threading.Lock()
                def tok(text,t=tokenizer_impl,lock=tok_lock):
                    with lock:return t.encode(text,add_special_tokens=False)
            estimator=VLLMBackend("fixed-reviewed-model","",contract.kv_bytes_per_token,contract.max_context,tokenize=tok)
            records[alias]=ProfileRuntime(contract,m,mf,tokpath,tok,estimator)
        self._profiles=MappingProxyType(records)
        if self.fixture:self._fixture_launcher=fixture_launcher
        if hetero:
            self.est=MappingProxyType({a:r.estimator for a,r in records.items()})
            self._describers=MappingProxyType({a:r.estimator.describe for a,r in records.items()})
        else:
            r=self._profiles[""];self.model=r.model;self.manifest=r.manifest;self.tokenizer=r.tokenizer;self.tokenize=r.tokenize;self.est=r.estimator;self._describers=self.est.describe
        self.tmp=tempfile.TemporaryDirectory(prefix="gf-ms-");os.chmod(self.tmp.name,0o700)
        self.instances={s.id:Instance(self,s,Path(self.tmp.name)/("s"+str(i)+".sock")) for i,s in enumerate(self.layout.slices)}
        self.closed=False
    @property
    def describers(self):
        # group_jobs requires a real dict; callers receive a fresh mapping, not
        # the live profile dispatch table. Legacy callable remains unchanged.
        return dict(self._describers) if self.layout.heterogeneous else self._describers
    @staticmethod
    def _check_mounts(model,tokenizer):
        if not all(os.statvfs(p).f_flag & os.ST_RDONLY for p in (model,tokenizer)):raise ValueError("trusted model/tokenizer tree must be mounted read-only")
    def runtime_for(self,s):
        return self._profiles[s.profile if getattr(self.layout,"heterogeneous",False) else ""]
    def before_start(self,s):
        if self.fixture:return
        report=discover()
        if (report["uuid"].lower()!=self.physical.lower() or report["total_mib"]!=self.layout.device_total_mib
            or report["free_mib"]<s.memory_mib+self.layout.reserve_mib):raise ModelSliceError("observed GPU free memory does not cover reviewed slice plus reserve")
        # Initial full artifact verification is outside the lease; the
        # operator mounts the reviewed tree read-only for the session.
        runtime=self.runtime_for(s)
        self._check_mounts(runtime.model,runtime.tokenizer)
        if digest(runtime.manifest)!=runtime.contract.model_manifest_sha256:
            raise ModelSliceError("reviewed model mount or manifest changed")
    def check_reserve(self):
        if self.fixture:return
        report=discover()
        if report["uuid"].lower()!=self.physical.lower() or report["total_mib"]!=self.layout.device_total_mib or report["free_mib"]<self.layout.reserve_mib:
            raise ModelSliceError("observed card reserve unavailable")
    def launch(self,s,path):
        if self.fixture:return self._fixture_launcher(s,path)
        env={k:os.environ[k] for k in ("PATH","LD_LIBRARY_PATH","TMPDIR") if k in os.environ}
        env.update(PYTHONNOUSERSITE="1",PYTHONDONTWRITEBYTECODE="1",HF_HUB_OFFLINE="1",TRANSFORMERS_OFFLINE="1",
                   HF_DATASETS_OFFLINE="1",VLLM_NO_USAGE_STATS="1",VLLM_WORKER_MULTIPROC_METHOD="spawn",CUDA_VISIBLE_DEVICES=self.physical)
        # Disable arbitrary extension flags and keep network API on UDS.
        runtime=self.runtime_for(s)
        args=engine_args(runtime.model,runtime.tokenizer,runtime.contract,s,path)
        return subprocess.Popen([sys.executable,str(ROOT/"vllm_slice_executor.py"),"--owned-wrapper",str(os.getpid()),"--",*args],
                                env=env,cwd=ROOT,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
    def batch_with_assignments(self,jobs):
        # One Hub lease at a time; no concurrent callers can independently
        # spend the same static slice budgets. close() waits for this bounded lease.
        if not self.batch_lock.acquire(blocking=False):raise ModelSliceError("another model slice lease is active")
        try:return self._batch(jobs)
        finally:self.batch_lock.release()
    def _batch(self,jobs):
        if self.closed or self.closing.is_set():raise ModelSliceError("model slices closed")
        if any(j.get("payload",{}).get("stream") is True for j in jobs):raise ModelSliceError("model slices currently non-streaming")
        grouped=group_jobs(self.layout,jobs,self.describers);result=[ModelSliceError("unconfirmed") for _ in jobs]
        deadline=time.monotonic()+self.lease_timeout
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(grouped)) as pool:
            tasks={pool.submit(self.instances[s].execute,items,deadline):items for s,items in grouped.items()}
            for f in concurrent.futures.as_completed(tasks):
                items=tasks[f]
                try:
                    for (i,_),value in zip(items,f.result()):result[i]=value
                except Exception:
                    for i,_ in items:result[i]=ModelSliceError("isolated model slice failed")
        return result
    def cache_report(self):
        # Reclaim idle model processes independently and never interrupt active.
        if self.idle_seconds and not self.closed and not self.closing.is_set():
            now=time.monotonic()
            for inst in self.instances.values():
                if inst.lock.acquire(blocking=False):
                    try:
                        if not self.closed and not self.closing.is_set() and inst.state=="ready" and now-inst.last_used>=self.idle_seconds:
                            inst._stop();break # bounded to one owned engine per heartbeat
                    finally:inst.lock.release()
        return None # no fabricated aggregate KV telemetry
    def lifecycle(self):
        return {k:{"state":v.state,"generation":v.generation,"last_error":v.last_error} for k,v in self.instances.items()}
    def close(self):
        self.closing.set()
        with self.batch_lock:
            if self.closed:return
            self.closed=True
            try:
                for inst in self.instances.values():
                    with inst.lock:inst._stop()
            finally:self.tmp.cleanup()


if __name__=="__main__":
    # This wrapper has no public API or tenant access. It is invoked by
    # trusted parent with a fixed command line assembled from reviewed config.
    if len(sys.argv)<5 or sys.argv[1]!="--owned-wrapper" or sys.argv[3]!="--" or sys.argv[4:6]!=["-m","vllm.entrypoints.openai.api_server"]:raise SystemExit(2)
    if os.getpgrp()!=os.getpid():raise SystemExit(2)
    raise SystemExit(wrapper(int(sys.argv[2]),sys.argv[4:]))

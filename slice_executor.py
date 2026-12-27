"""Independent, bounded trusted matrix contexts per software slice, no GPU hooks.

Explicitly experimental. CPU mode is a local process-isolation fixture.
CUDA mode uses PyTorch's process-local caching allocator cap and whole-card
CUDA contexts; no guarantee about other allocations, SM shares or GPU faults.
"""
import argparse
import concurrent.futures
import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path
from broker import CPUBackend,TorchBackend,describe
from software_slices import parse_layout,group_jobs,MIB
from telemetry import discover

MAX_WIRE=16*1024*1024
ROOT=Path(__file__).resolve().parent
UUID=re.compile(r"GPU-[0-9a-fA-F-]{36}")
class SliceFailure(RuntimeError):pass


def strict_json(data):
    if len(data)>MAX_WIRE:raise ValueError("slice message exceeds cap")
    return json.loads(data,parse_constant=lambda _:(_ for _ in ()).throw(ValueError("nonfinite JSON")))


def idle_device(report):
    # Parent owns the only visible card; reject pre-existing compute processes.
    # This is a point-in-time check, not a guarantee against later outside use.
    p=subprocess.run(["nvidia-smi","--query-compute-apps=pid,gpu_uuid","--format=csv,noheader,nounits"],capture_output=True,text=True,timeout=10,check=True)
    if p.stdout.strip():raise RuntimeError("pre-existing GPU compute process; dedicated device required")
    # Local PID namespace check is supplementary; operators must verify host
    # mode too. Never invoke a control command or start MPS.
    ps=subprocess.run(["ps","-eo","comm="],capture_output=True,text=True,timeout=5,check=True)
    if any(n.strip().startswith("nvidia-cuda-mp") for n in ps.stdout.splitlines()):raise RuntimeError("MPS process detected")
    if report["mig"].lower() not in ("disabled","n/a","[n/a]","not supported","[not supported]"):raise RuntimeError("MIG prohibited")


class SliceExecutor:
    def __init__(self,layout,backend,physical_id,timeout=45):
        self.layout=parse_layout(layout,backend);self.layout_digest=self.layout.digest;self.mode=backend;self.physical=physical_id
        if not 1<=timeout<=120:raise ValueError("slice timeout must be 1..120 sec")
        self.timeout=timeout;self.last_run={};self._lock=threading.Lock();self._lease_lock=threading.Lock()
        if backend=="cuda":
            report=discover()
            if not UUID.fullmatch(physical_id) or report["uuid"].lower()!=physical_id.lower() or report["total_mib"]!=self.layout.device_total_mib:raise RuntimeError("approved physical GPU inventory mismatch")
            if any(k.startswith("CUDA_MPS_") for k in os.environ):raise RuntimeError("MPS configuration prohibited")
            idle_device(report)
        elif not physical_id.startswith("demo-cpu-"):raise ValueError("CPU slice fixture requires demo identity")

    def _child_env(self):
        # No Hub token, proxy credentials, or inherited model/allocator options.
        # Local trusted runtime may need its OS library paths; CUDA allocator
        # behavior is fixed here, not supplied by a tenant.
        env={k:os.environ[k] for k in ("PATH","LD_LIBRARY_PATH","SYSTEMROOT","TMPDIR") if k in os.environ}
        env.update(PYTHONNOUSERSITE="1",PYTHONDONTWRITEBYTECODE="1",PYTHONUNBUFFERED="1",OMP_NUM_THREADS="1")
        if self.mode=="cuda":env.update(CUDA_VISIBLE_DEVICES=self.physical)
        return env

    def _spawn(self,slice):
        return subprocess.Popen([sys.executable,"-u",str(ROOT/"slice_executor.py"),"--child","--parent-pid",str(os.getpid())],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,env=self._child_env(),cwd=ROOT)

    def _run_slice(self,s,items):
        # One ephemeral process/context per slice for this lease. No tensor IPC.
        msg={"backend":self.mode,"layout":self.layout.raw(),"slice_id":s.id,"payloads":[p for _,p in items]}
        raw=json.dumps(msg,allow_nan=False,separators=(",",":")).encode()
        if len(raw)>MAX_WIRE:raise SliceFailure("slice request too large")
        p=self._spawn(s)
        try:
            with self._lock:self.last_run[s.id]={"pid":p.pid,"state":"started"}
            try:out,_=p.communicate(raw,timeout=self.timeout)
            except subprocess.TimeoutExpired:
                p.kill();p.communicate();raise SliceFailure("slice execution deadline exceeded")
            if p.returncode:raise SliceFailure("slice child failed")
            parsed=strict_json(out)
            if type(parsed) is not dict or set(parsed)!={"results","allocator_peak_bytes"} or not isinstance(parsed["results"],list) or len(parsed["results"])!=len(items):raise SliceFailure("invalid slice result")
            peak=parsed["allocator_peak_bytes"]
            if self.mode=="cuda" and (type(peak) is not int or not 0<=peak<=s.bytes):raise SliceFailure("allocator peak exceeded reviewed cap")
            if self.mode=="cpu" and peak is not None:raise SliceFailure("CPU fixture cannot provide GPU allocator evidence")
            with self._lock:self.last_run[s.id].update(state="succeeded",allocator_peak_bytes=peak)
            return parsed["results"]
        except Exception:
            with self._lock:self.last_run[s.id].update(state="failed")
            if p.poll() is None:p.kill();p.communicate()
            raise

    def batch_with_assignments(self,jobs):
        # A concurrent caller must not consume the same static slice budget
        # twice. The trusted Worker runs one lease at a time.
        if not self._lease_lock.acquire(blocking=False):raise SliceFailure("another software slice lease is active")
        try:return self._batch(jobs)
        finally:self._lease_lock.release()

    def _batch(self,jobs):
        grouped=group_jobs(self.layout,jobs,describe)
        if self.mode=="cuda":
            report=discover()
            if report["uuid"].lower()!=self.physical.lower() or report["total_mib"]!=self.layout.device_total_mib:raise RuntimeError("approved GPU changed")
            idle_device(report)
        with self._lock:self.last_run={}
        results=[SliceFailure("unconfirmed") for _ in jobs]
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(grouped)) as pool:
            submitted={pool.submit(self._run_slice,self.layout.by_id(sid),items):items for sid,items in grouped.items()}
            for f in concurrent.futures.as_completed(submitted):
                items=submitted[f]
                try:
                    for (i,_),value in zip(items,f.result()):results[i]=value
                except Exception:
                    for i,_ in items:results[i]=SliceFailure("isolated slice execution failed")
        return results


def child(parent_pid):
    def watchdog():
        while os.getppid()==parent_pid:time.sleep(.25)
        os._exit(2)
    if os.getppid()!=parent_pid:return 2
    threading.Thread(target=watchdog,daemon=True).start()
    try:
        request=strict_json(sys.stdin.buffer.read(MAX_WIRE+1))
        if type(request) is not dict or set(request)!={"backend","layout","slice_id","payloads"}:raise ValueError("invalid private slice protocol")
        mode=request["backend"];layout=parse_layout(request["layout"],mode);s=layout.by_id(request["slice_id"])
        if s is None or not isinstance(request["payloads"],list):raise ValueError("invalid child slice")
        jobs=[dict(id=str(i),payload=p,slice_id=s.id,slice_layout_sha256=layout.digest) for i,p in enumerate(request["payloads"])]
        group_jobs(layout,jobs,describe)
        if mode=="cpu":backend=CPUBackend();peak=None
        else:
            import torch
            if "CUDA_VISIBLE_DEVICES" not in os.environ or not UUID.fullmatch(os.environ["CUDA_VISIBLE_DEVICES"]) or not torch.cuda.is_available() or torch.cuda.device_count()!=1:raise RuntimeError("exclusive visible physical CUDA device required")
            actual=int(torch.cuda.get_device_properties(0).total_memory)
            if actual<(layout.budget_mib+layout.reserve_mib)*MIB:raise RuntimeError("actual GPU memory below reviewed layout including safety reserve")
            fraction=s.bytes/actual
            if not 0<fraction<=.9:raise RuntimeError("unsafe allocator fraction")
            backend=TorchBackend(fraction=fraction)
            applied=torch.cuda.memory.get_per_process_memory_fraction(0)
            if abs(applied-fraction)>1e-6:raise RuntimeError("allocator limit not applied")
            torch.cuda.reset_peak_memory_stats(0)
        values=backend.batch(request["payloads"])
        if mode=="cuda":
            torch.cuda.synchronize(0);peak=int(torch.cuda.max_memory_reserved(0))
            if peak>s.bytes:raise RuntimeError("allocator peak above cap")
        out=json.dumps({"results":values,"allocator_peak_bytes":peak},allow_nan=False,separators=(",",":")).encode()
        if len(out)>MAX_WIRE:raise RuntimeError("slice response exceeds cap")
        sys.stdout.buffer.write(out);sys.stdout.buffer.flush();return 0
    except Exception:
        # No error details or model outputs exposed for a failed slice.
        return 2


if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--child",action="store_true",required=True);p.add_argument("--parent-pid",required=True,type=int);a=p.parse_args();raise SystemExit(child(a.parent_pid))

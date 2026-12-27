"""Local control-plane admission budgets. Not a distributed DDoS boundary."""
import threading,time,socket
from collections import Counter
MIB=1024*1024
MAX_BODY=9*MIB
SMALL_BODY=64*1024

class Ingress:
    def __init__(self,header_seconds=10,body_seconds=15,large_budget=18*MIB,stream_per_tenant=8,stream_total=64):
        if not 0.5<=header_seconds<=60 or not 0.5<=body_seconds<=60:raise ValueError("input deadlines 0.5..60 seconds")
        if type(large_budget) is not int or not MAX_BODY<=large_budget<=128*MIB:raise ValueError("large body budget 9..128 MiB per lane")
        if not 1<=stream_per_tenant<=stream_total<=64:raise ValueError("invalid stream limits")
        self.header_seconds=header_seconds;self.body_seconds=body_seconds;self.large_budget=large_budget
        self.stream_per_tenant=stream_per_tenant;self.stream_total=stream_total
        self.lock=threading.Lock();self.deadlines={};self.timed_out=set();self.counts=Counter();self.bytes=Counter();self.big=Counter();self.streams=Counter();self.stream_count=0
    def input(self,sock,phase):
        with self.lock:
            if not self._current(sock):return False
            self.deadlines[sock]=(time.monotonic()+(self.header_seconds if phase=="header" else self.body_seconds),phase)
            return True
    def _timeout(self,sock,phase,closing=False):
        self.deadlines.pop(sock,None);self.timed_out.add(sock)
        self.counts["input_shutdown" if closing else "input_timeout_"+phase]+=1
        try:sock.shutdown(socket.SHUT_RDWR)
        except OSError:pass
    def _current(self,sock):
        old=self.deadlines.get(sock)
        if old and old[0]<=time.monotonic():self._timeout(sock,old[1])
        return sock not in self.timed_out
    def done(self,sock):
        with self.lock:
            ok=self._current(sock)
            self.deadlines.pop(sock,None)
            return ok
    def forget(self,sock):
        with self.lock:self.deadlines.pop(sock,None);self.timed_out.discard(sock)
    def expire(self,all_inputs=False):
        now=time.monotonic()
        with self.lock:
            for sock,(when,phase) in list(self.deadlines.items()):
                if all_inputs or when<=now:
                    self._timeout(sock,phase,closing=all_inputs)
    def bump(self,key):
        with self.lock:self.counts[key]+=1
    def body(self,n,role,name):
        lane=("worker" if role=="worker" else "client") if n>SMALL_BODY else "small"
        limit=8*MIB if lane=="small" else self.large_budget
        principal=(lane,name)
        with self.lock:
            # Account declared wire bytes through parsing, dispatch and reply.
            # Large worker receipts have their own lane; one tenant cannot hold it.
            if self.bytes[lane]+n>limit or (lane!="small" and self.big[principal]>=1):
                self.counts["body_rejected_"+lane]+=1;return None
            self.bytes[lane]+=n
            if lane!="small":self.big[principal]+=1
            return (lane,n,principal)
    def release_body(self,ticket):
        lane,n,p=ticket
        with self.lock:
            self.bytes[lane]-=n
            if lane!="small":
                self.big[p]-=1
                if not self.big[p]:del self.big[p]
    def stream(self,tenant):
        with self.lock:
            if self.stream_count>=self.stream_total or self.streams[tenant]>=self.stream_per_tenant:
                self.counts["stream_rejected"]+=1;return False
            self.stream_count+=1;self.streams[tenant]+=1;return True
    def release_stream(self,tenant):
        with self.lock:
            self.stream_count-=1;self.streams[tenant]-=1
            if not self.streams[tenant]:del self.streams[tenant]
    def metrics(self):
        with self.lock:
            lines=[]
            for k in ("connection_rejected","input_timeout_header","input_timeout_body","input_shutdown","body_rejected_small","body_rejected_client","body_rejected_worker","stream_rejected"):
                lines.extend([f"# TYPE gpu_fabric_ingress_{k}_total counter",f"gpu_fabric_ingress_{k}_total {self.counts[k]}"])
            lines.append("# TYPE gpu_fabric_ingress_reserved_body_bytes gauge")
            for lane in ("small","client","worker"):lines.append(f'gpu_fabric_ingress_reserved_body_bytes{{lane="{lane}"}} {self.bytes[lane]}')
            lines.extend(["# TYPE gpu_fabric_ingress_active_streams gauge",f"gpu_fabric_ingress_active_streams {self.stream_count}"])
            lines.extend(["# TYPE gpu_fabric_ingress_pending_inputs gauge",f"gpu_fabric_ingress_pending_inputs {len(self.deadlines)}"])
            return "\n".join(lines)+"\n"

class HeaderReader:
    """Limit total buffered header bytes, including folded and duplicate lines."""
    def __init__(self,raw,limit=32*1024):
        self.raw=raw;self.remaining=limit
    def readline(self,limit=-1):
        from http.client import LineTooLong
        cap=self.remaining+1 if limit<0 else min(limit,self.remaining+1)
        v=self.raw.readline(cap)
        self.remaining-=len(v)
        if self.remaining<0:raise LineTooLong("aggregate headers")
        return v

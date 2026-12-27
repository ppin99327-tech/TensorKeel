"""Application-level GPU compute service: no GPU virtualization, driver hooks or virtual CUDA calls.
Single trusted executor owns a whole physical GPU; tenants submit bounded application operations.
"""
import threading, math, json, time, uuid, hashlib, fcntl
from collections import defaultdict
from dataclasses import dataclass
from sqlite_security import connect_checked,BROKER_DDL,sqlite3,require_sqlite
class BrokerError(ValueError):pass
@dataclass(frozen=True)
class Tenant:
    weight:int
    max_pending:int
    max_pending_bytes:int
    max_job_bytes:int
    daily_units:int
def matrix(v):
    if not isinstance(v,list) or not 1<=len(v)<=512 or not isinstance(v[0],list) or not 1<=len(v[0])<=512:raise BrokerError("matrix must be rectangular, dimension 1..512")
    n=len(v[0])
    if any(not isinstance(r,list) or len(r)!=n for r in v):raise BrokerError("ragged matrix")
    for r in v:
        for x in r:
            if type(x) not in (float,int) or abs(x)>1e6 or not math.isfinite(x):raise BrokerError("invalid numeric value")
    return len(v),n
def describe(payload):
    if not isinstance(payload,dict) or set(payload)!={"op","a","b"} or payload["op"]!="matmul":raise BrokerError("supported operation: explicit matrix multiplication")
    m,k=matrix(payload["a"]);k2,n=matrix(payload["b"])
    if k!=k2:raise BrokerError("matrix dimensions mismatch")
    # Conservative logical reservation for inputs, output, copies and working buffers.
    # Not an allocator or hardware-enforced GPU memory cap.
    memory=4*(m*k+k*n+m*n)*3+65536
    units=max(1,math.ceil(2*m*k*n/1000000))
    return f"{m}x{k}x{n}",memory,units
class CPUBackend:
    name="cpu-reference"
    def batch(self,payloads):
        return [[[sum(x*y for x,y in zip(row,col)) for col in zip(*p["b"])] for row in p["a"]] for p in payloads]
class TorchBackend:
    name="nvidia-cuda-batched"
    def __init__(self,fraction=.8):
        import torch
        if not torch.cuda.is_available() or torch.cuda.device_count()!=1:raise RuntimeError("requires exactly one whole NVIDIA CUDA GPU")
        # Standard application allocator cap, not a hardware partition; non-PyTorch allocations excluded.
        if not 0<fraction<=.9:raise ValueError("fraction 0..0.9")
        torch.cuda.set_per_process_memory_fraction(fraction,0)
        self.torch=torch
    def batch(self,payloads):
        t=self.torch
        with t.inference_mode():
            a=t.tensor([p["a"] for p in payloads],dtype=t.float32,device="cuda:0")
            b=t.tensor([p["b"] for p in payloads],dtype=t.float32,device="cuda:0")
            c=t.bmm(a,b)
            return c.cpu().tolist()
class Broker:
    def __init__(self,db,tenants,backend,batch_bytes=64*1024*1024,batch_size=16):
        require_sqlite()
        self.tenant=tenants;self.backend=backend;self.batch_bytes=batch_bytes;self.batch_size=batch_size
        if not tenants or not 1<=batch_size<=64 or batch_bytes<131072:raise ValueError("bad limits")
        if any(min(t.weight,t.max_pending,t.max_pending_bytes,t.max_job_bytes,t.daily_units)<=0 for t in tenants.values()):raise ValueError("bad tenant quota")
        self.lock=threading.RLock();self.cv=threading.Condition(self.lock);self.deficit=defaultdict(int);self.next_idx=0;self.stop=False
        self.lockfile=None
        if db!=":memory:":
            self.lockfile=open(db+".lock","a")
            try:fcntl.flock(self.lockfile.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            except OSError as e:self.lockfile.close();raise RuntimeError("only one executor per ledger") from e
        try:
            self.db=connect_checked(db,"broker",allow_partial=True,check_same_thread=False,isolation_level=None,timeout=30)
            self.db.row_factory=sqlite3.Row
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute(BROKER_DDL)
        except Exception:
            if getattr(self,"db",None):self.db.close()
            if self.lockfile:self.lockfile.close()
            raise
        # Pure operations are retryable by an explicit new request, not automatically replayed.
        self.db.execute("UPDATE jobs SET status='failed', error='executor restarted after dispatch; submit new idempotency key',payload='',ended=? WHERE status='running'",(time.time(),))
    def submit(self,tenant,payload,idempotency):
        if tenant not in self.tenant:raise BrokerError("unknown tenant")
        if not isinstance(idempotency,str) or not 1<=len(idempotency)<=128:raise BrokerError("idempotency key required")
        shape,b,units=(self.backend.describe(payload) if hasattr(self.backend,"describe") else describe(payload));q=self.tenant[tenant]
        serial=json.dumps(payload,separators=(",",":"),allow_nan=False);digest=hashlib.sha256(serial.encode()).hexdigest()
        with self.cv:
            existing=self.db.execute("SELECT id,hash FROM jobs WHERE tenant=? AND idempotency=?",(tenant,idempotency)).fetchone()
            if existing:
                if digest!=existing["hash"]:raise BrokerError("idempotency key conflicts with different payload")
                return existing["id"]
            count,total=self.db.execute("SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM jobs WHERE tenant=? AND status IN ('queued','running')",(tenant,)).fetchone()
            day=int(time.time()//86400)
            consumed=self.db.execute("SELECT COALESCE(SUM(units),0) FROM jobs WHERE tenant=? AND day=? AND status!='cancelled'",(tenant,day)).fetchone()[0]
            if b>min(q.max_job_bytes,self.batch_bytes):raise BrokerError("single job budget exceeded")
            if count>=q.max_pending or total+b>q.max_pending_bytes:raise BrokerError("tenant outstanding budget exceeded")
            if consumed+units>q.daily_units:raise BrokerError("daily normalized compute quota exceeded")
            job_id=str(uuid.uuid4())
            self.db.execute("INSERT INTO jobs(id,tenant,idempotency,hash,payload,shape,bytes,units,status,created,day) VALUES (?,?,?,?,?,?,?,?,?,?,?)",(job_id,tenant,idempotency,digest,serial,shape,b,units,"queued",time.time(),day))
            self.cv.notify_all();return job_id
    def get(self,tenant,job):
        with self.lock:
            row=self.db.execute("SELECT id,status,shape,bytes,units,created,started,ended,result,error FROM jobs WHERE id=? AND tenant=?",(job,tenant)).fetchone()
            if not row:return None
            d=dict(row);d["estimated_bytes"]=d.pop("bytes");d["normalized_compute_units"]=d.pop("units")
            if d["result"] is not None:d["result"]=json.loads(d["result"])
            return d
    def cancel(self,tenant,job):
        with self.lock:
            row=self.db.execute("SELECT status FROM jobs WHERE id=? AND tenant=?",(job,tenant)).fetchone()
            if not row:return False
            if row["status"]=="cancelled":return True
            if row["status"]!="queued":raise BrokerError("only queued jobs can be cancelled")
            self.db.execute("UPDATE jobs SET status='cancelled',payload='',ended=? WHERE id=?",(time.time(),job));return True
    def usage(self,tenant):
        with self.lock:
            day=int(time.time()//86400)
            count,mem=self.db.execute("SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM jobs WHERE tenant=? AND status IN ('queued','running')",(tenant,)).fetchone()
            units=self.db.execute("SELECT COALESCE(SUM(units),0) FROM jobs WHERE tenant=? AND day=? AND status!='cancelled'",(tenant,day)).fetchone()[0]
            return {"tenant":tenant,"outstanding":count,"reserved_estimated_bytes":mem,"daily_normalized_units":units,"quota":self.tenant[tenant].__dict__,"backend":self.backend.name,"hardware_memory_isolation":False}
    def _pick(self):
        # Deficit round robin with weighted quanta and FIFO per tenant. Work costs are normalized FLOPs.
        names=list(self.tenant);batch=[];shape=None;used=0;idle_visits=0;visits=0
        while len(batch)<self.batch_size and visits<1024*len(names):
            name=names[self.next_idx%len(names)];self.next_idx=(self.next_idx+1)%len(names);visits+=1
            self.deficit[name]=min(4096,self.deficit[name]+self.tenant[name].weight)
            count_before=len(batch)
            while len(batch)<self.batch_size:
                row=self.db.execute("SELECT * FROM jobs WHERE tenant=? AND status='queued' ORDER BY created,id LIMIT 1",(name,)).fetchone()
                if row is None:self.deficit[name]=0;break
                if self.deficit[name]<row["units"] or (shape is not None and row["shape"]!=shape) or used+row["bytes"]>self.batch_bytes:break
                shape=row["shape"];used+=row["bytes"];self.deficit[name]-=row["units"]
                self.db.execute("UPDATE jobs SET status='running',started=? WHERE id=?",(time.time(),row["id"]))
                batch.append(dict(row))
            idle_visits=idle_visits+1 if len(batch)==count_before else 0
            if not self.db.execute("SELECT 1 FROM jobs WHERE status='queued' LIMIT 1").fetchone():break
            if batch and idle_visits>=len(names):break
        return batch
    def run_once(self):
        with self.lock:
            jobs=self._pick()
        if not jobs:return 0
        try:
            result=self.backend.batch([json.loads(j["payload"]) for j in jobs])
            if len(result)!=len(jobs):raise RuntimeError("backend result count mismatch")
            values=[json.dumps(r,allow_nan=False,separators=(",",":")) for r in result]
            with self.lock:
                for j,r in zip(jobs,values):
                    self.db.execute("UPDATE jobs SET status='succeeded',result=?,payload='',ended=? WHERE id=?",(r,time.time(),j["id"]))
        except Exception:
            # Avoid exposing another tenant's payload or exception stack trace.
            with self.lock:
                for j in jobs:self.db.execute("UPDATE jobs SET status='failed',error='backend execution failed',payload='',ended=? WHERE id=?",(time.time(),j["id"]))
        return len(jobs)
    def loop(self):
        while True:
            with self.cv:
                if self.stop:return
                if not self.db.execute("SELECT 1 FROM jobs WHERE status='queued' LIMIT 1").fetchone():
                    self.cv.wait(timeout=.5);continue
            self.run_once()
    def close(self):
        # Signal worker; caller joins worker before destroy().
        with self.cv:self.stop=True;self.cv.notify_all()
    def destroy(self):
        with self.lock:
            self.db.close()
            if self.lockfile:
                fcntl.flock(self.lockfile.fileno(),fcntl.LOCK_UN);self.lockfile.close()

"""Reviewed application-slice allocation, not a hardware virtual GPU driver.

One parent Worker owns the whole physical card. A slice is an owned bounded
application execution process; the allocator budget concerns that trusted
application only. Never expose arbitrary code or CUDA APIs to tenants.
"""
from dataclasses import dataclass
import hashlib
import json
import re
from pathlib import PurePosixPath

MIB=1024*1024
ID=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")


def integer(v,lower,upper):
    return type(v) is int and lower<=v<=upper


@dataclass(frozen=True)
class Slice:
    id:str
    tenant:str
    memory_mib:int
    max_units:int
    max_jobs:int
    model_mib:int=0
    kv_mib:int=0
    workspace_mib:int=0
    profile:str=""
    @property
    def bytes(self):return self.memory_mib*MIB
    @property
    def request_bytes(self):
        # KV reservation is deliberately smaller than the configured cache pool.
        return (self.kv_mib*MIB*4//5) if self.kv_mib else self.bytes
    def raw(self):
        r=dict(id=self.id,tenant=self.tenant,memory_mib=self.memory_mib,max_units=self.max_units,max_jobs=self.max_jobs)
        if self.kv_mib:r.update(model_mib=self.model_mib,kv_mib=self.kv_mib,workspace_mib=self.workspace_mib)
        if self.profile:r["profile"]=self.profile
        return r


@dataclass(frozen=True)
class ModelContract:
    model_manifest_sha256:str
    kv_bytes_per_token:int
    max_context:int
    tokenizer_subpath:str
    def raw(self):return dict(model_manifest_sha256=self.model_manifest_sha256,kv_bytes_per_token=self.kv_bytes_per_token,max_context=self.max_context,tokenizer_subpath=self.tokenizer_subpath)

def parse_contract(raw):
    keys={"model_manifest_sha256","kv_bytes_per_token","max_context","tokenizer_subpath"}
    if type(raw) is not dict or set(raw)!=keys:raise ValueError("invalid model contract fields")
    digest=raw["model_manifest_sha256"];sub=raw["tokenizer_subpath"]
    if type(digest) is not str or not re.fullmatch(r"[0-9a-f]{64}",digest) or not integer(raw["kv_bytes_per_token"],1,2**30) or not integer(raw["max_context"],128,16384) or type(sub) is not str or not sub or PurePosixPath(sub).is_absolute() or ".." in PurePosixPath(sub).parts or "\\" in sub:raise ValueError("vLLM layout needs reviewed model/tokenizer contract")
    return ModelContract(**raw)

@dataclass(frozen=True)
class Layout:
    device_total_mib:int
    reserve_mib:int
    slices:tuple
    backend:str="cpu"
    model_manifest_sha256:str=""
    kv_bytes_per_token:int=0
    max_context:int=0
    tokenizer_subpath:str=""
    model_contracts:tuple=()
    @property
    def heterogeneous(self):return bool(self.model_contracts)
    @property
    def profiles(self):return tuple(k for k,_ in self.model_contracts)
    def model_contract(self,profile=None):
        if self.heterogeneous:
            return next((v for k,v in self.model_contracts if k==profile),None)
        if self.backend=="vllm":return ModelContract(self.model_manifest_sha256,self.kv_bytes_per_token,self.max_context,self.tokenizer_subpath)
        return None
    def by_tenant(self,t):return next((s for s in self.slices if s.tenant==t),None)
    def by_id(self,id):return next((s for s in self.slices if s.id==id),None)
    @property
    def budget_mib(self):return sum(s.memory_mib for s in self.slices)
    def raw(self):
        r={"device_total_mib":self.device_total_mib,"reserve_mib":self.reserve_mib,"slices":[s.raw() for s in self.slices]}
        if self.heterogeneous:r["models"]={k:v.raw() for k,v in self.model_contracts}
        elif self.backend=="vllm":r.update(self.model_contract().raw())
        return r
    @property
    def digest(self):return hashlib.sha256(json.dumps(self.raw(),sort_keys=True,separators=(",",":")).encode()).hexdigest()


def parse_layout(raw,backend):
    fields={"device_total_mib","reserve_mib","slices"}
    multi=backend=="vllm" and type(raw) is dict and "models" in raw
    if backend=="vllm":fields|=({"models"} if multi else {"model_manifest_sha256","kv_bytes_per_token","max_context","tokenizer_subpath"})
    if backend not in ("cpu","cuda","vllm") or type(raw) is not dict or set(raw)!=fields:raise ValueError("software slice layout requires CPU fixture or trusted CUDA application backend")
    contracts={}
    if multi:
        models=raw["models"]
        if type(models) is not dict or not 1<=len(models)<=16 or any(type(k) is not str or not ID.fullmatch(k) or k=="matmul" for k in models):raise ValueError("invalid model profile map")
        contracts={k:parse_contract(v) for k,v in models.items()}
    elif backend=="vllm":parse_contract({k:raw[k] for k in fields-{"device_total_mib","reserve_mib","slices"}})
    total=raw["device_total_mib"];reserve=raw["reserve_mib"];items=raw["slices"]
    if not integer(total,2,1048576) or not integer(reserve,1,total-1) or type(items) is not list or not 1<=len(items)<=16:raise ValueError("invalid slice capacity")
    # Reserve context/driver overhead. This is a conservative admission rule,
    # not a measured bound on non-allocator GPU allocations.
    if backend in ("cuda","vllm") and reserve<max((total+9)//10,512*len(items)):raise ValueError("reviewed CUDA safety reserve insufficient")
    result=[]
    for s in items:
        fields={"id","tenant","memory_mib","max_units","max_jobs"}
        if backend=="vllm":fields|={"model_mib","kv_mib","workspace_mib"}
        if multi:fields.add("profile")
        if type(s) is not dict or set(s)!=fields:raise ValueError("invalid slice fields")
        if multi and (type(s["profile"]) is not str or s["profile"] not in contracts):raise ValueError("slice references unreviewed model profile")
        if backend=="vllm":
            if any(not integer(s[k],1,total) for k in ("model_mib","kv_mib","workspace_mib")) or not integer(s["memory_mib"],1,total) or sum(s[k] for k in ("model_mib","kv_mib","workspace_mib"))>s["memory_mib"]:
                raise ValueError("model, KV and workspace must fit within the slice reservation")
        if any(type(s[k]) is not str or not ID.fullmatch(s[k]) for k in ("id","tenant")):raise ValueError("invalid slice or tenant identifier")
        if not integer(s["memory_mib"],256 if backend in ("cuda","vllm") else 1,total) or not integer(s["max_units"],1,10**12) or not integer(s["max_jobs"],1,8):raise ValueError("invalid slice limits")
        result.append(Slice(**s))
    if len({s.id for s in result})!=len(result) or len({s.tenant for s in result})!=len(result):raise ValueError("slice IDs and owners must be unique within one card")
    if multi and {s.profile for s in result}!=set(contracts):raise ValueError("unused model contracts are not admitted")
    if sum(s.memory_mib for s in result)+reserve>total:raise ValueError("software slice memory oversubscription refused")
    return Layout(total,reserve,tuple(sorted(result,key=lambda s:s.id)),backend,raw.get("model_manifest_sha256",""),raw.get("kv_bytes_per_token",0),raw.get("max_context",0),raw.get("tokenizer_subpath",""),tuple(sorted(contracts.items())))


def group_jobs(layout,jobs,describe):
    """Independent runtime verification of Hub-provided slice assignments.

    Only the trusted parent sees layout and assignment; payloads cannot carry a
    slice ID or choose a tenant. Every partition is rechecked before execution.
    """
    grouped={};seen=set();budgets={}
    if not isinstance(jobs,list) or not jobs or len(jobs)>64:raise ValueError("invalid lease jobs")
    for i,j in enumerate(jobs):
        required={"id","payload","slice_id","slice_layout_sha256"}|({"model_profile"} if layout.heterogeneous else set())
        if type(j) is not dict or set(j)!=required or j["slice_layout_sha256"]!=layout.digest:raise ValueError("missing or mismatched slice assignment")
        if not isinstance(j["id"],str) or not 1<=len(j["id"])<=128 or j["id"] in seen:raise ValueError("duplicate/malformed job id")
        seen.add(j["id"]);s=layout.by_id(j["slice_id"])
        if s is None:raise ValueError("unknown slice")
        if layout.heterogeneous:
            if j["model_profile"]!=s.profile or type(describe) is not dict or s.profile not in describe:raise ValueError("slice/model profile mismatch")
            shape,b,u=describe[s.profile](j["payload"])
        else:shape,b,u=describe(j["payload"])
        # Reject broken or compromised estimator outputs before they can
        # reduce a prior job charge or bypass a fixed slice reservation.
        if not isinstance(shape,str) or not 1<=len(shape)<=256 or not integer(b,1,s.request_bytes) or not integer(u,1,s.max_units):raise ValueError("invalid slice estimator charge")
        old=budgets.get(s.id,(0,0,0,None))
        if old[0]+b>s.request_bytes or old[1]+u>s.max_units or old[2]+1>s.max_jobs or (layout.backend!="vllm" and old[3] is not None and shape!=old[3]):raise ValueError("slice batch exceeds reservation or mixes shapes")
        budgets[s.id]=(old[0]+b,old[1]+u,old[2]+1,shape)
        grouped.setdefault(s.id,[]).append((i,j["payload"]))
    return grouped

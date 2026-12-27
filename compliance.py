"""Commercial admission policy. Valid signature proves an internal reviewer attestation,
not a legal opinion, OEM authorization, runtime hardware attestation, or patent clearance.
"""
import json,hashlib,subprocess,re,math,time
from pathlib import Path
from broker import BrokerError
HEX=re.compile(r"[0-9a-f]{64}")
IMAGE=re.compile(r"[^\s@]+@sha256:[0-9a-f]{64}")
FEATURES=("cost_sla","best_fit","kv_gate","external_kv","pure_retry","capacity_recommendation")
PRODUCT="TensorKeel-1.0.0-rc2"
COMMERCIAL_SCHEMA="tensorkeel-commercial-review-v2"
MARKET=re.compile(r"[A-Z]{2}")
def read_limited(path,max_size):
    with open(path,"rb") as f:d=f.read(max_size+1)
    if not 1<=len(d)<=max_size:raise ValueError("invalid review file size")
    return d
def sha(data):return hashlib.sha256(data).hexdigest()
def strict_json(raw):
    def pairs(items):
        ret={}
        for k,v in items:
            if k in ret:raise ValueError("duplicate review field")
            ret[k]=v
        return ret
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=lambda x:(_ for _ in ()).throw(ValueError("non-finite JSON")))
def date_ok(t,now):return type(t) in (int,float) and math.isfinite(t) and t>now
def evidence(v,now):
    return isinstance(v,dict) and isinstance(v.get("reference"),str) and 1<=len(v["reference"])<=256 and date_ok(v.get("expires_at"),now)
def fto_evidence(v,now=None):
    """Internal counsel-review evidence, not a legal opinion or patent clearance."""
    if type(v) is not dict or set(v)!={"reference","reviewer","reviewed_at","expires_at","decision"}:return False
    if (v["decision"]!="approved" or any(type(v[k]) is not str or not 1<=len(v[k].strip())<=256 for k in ("reference","reviewer"))):return False
    at,expires=v["reviewed_at"],v["expires_at"]
    if any(type(x) not in (int,float) or not math.isfinite(x) for x in (at,expires)) or not 0<at<expires:return False
    return now is None or at<=now<expires

def image_ref(s):return isinstance(s,str) and bool(IMAGE.fullmatch(s))
def hash_value(s):return isinstance(s,str) and bool(HEX.fullmatch(s))
class Compliance:
    def __init__(self,mode="development",manifest=None,digest=None,market=None):
        if mode not in ("development","commercial"):raise ValueError("invalid release mode")
        self.mode=mode;self.manifest=manifest or {};self.digest=digest;self.market=market
        if mode=="commercial":
            if not digest or not hash_value(digest) or not market:raise ValueError("signed review and market required")
            if self.manifest.get("template_only") is not False or self.manifest.get("product")!=PRODUCT:raise ValueError("review not for this release")
            if self.manifest.get("schema")!=COMMERCIAL_SCHEMA:raise ValueError("commercial review schema v2 required; prior reviews must be renewed")
            markets=self.manifest.get("markets")
            if (type(markets) is not list or not markets or len(markets)>249 or
                any(type(m) is not str or not MARKET.fullmatch(m) for m in markets) or len(set(markets))!=len(markets) or market not in markets):raise ValueError("deployment market not covered")
            fto=self.manifest.get("market_fto_reviews")
            if type(fto) is not dict or set(fto)!=set(markets) or not all(fto_evidence(v) for v in fto.values()):raise ValueError("exact market-specific FTO review evidence required")
            if not isinstance(self.manifest.get("reviewer"),str) or not self.manifest["reviewer"].strip():raise ValueError("reviewer required")
            if not isinstance(self.manifest.get("review_id"),str) or not self.manifest["review_id"].strip():raise ValueError("review ID required")
            if not evidence(self.manifest.get("distribution_review"),0):raise ValueError("distribution review required")
            for k in ("hub_image","worker_image"):
                if not image_ref(self.manifest.get(k)):raise ValueError("approved immutable image digest required")
            for k in ("hub_sbom_sha256","worker_sbom_sha256"):
                if not hash_value(self.manifest.get(k)):raise ValueError("reviewed SBOM hash required")
            if not isinstance(self.manifest.get("devices"),dict) or not isinstance(self.manifest.get("profiles",{}),dict) or not isinstance(self.manifest.get("features",{}),dict):raise ValueError("invalid approval structure")
    @classmethod
    def from_config(cls,c,now=None):
        c=c or {};mode=c.get("mode","development")
        if mode=="development":return cls()
        if mode!="commercial":raise ValueError("invalid release mode")
        m,s,p=(c[k] for k in ("manifest_path","signature_path","public_key_path"))
        raw=read_limited(m,2*1024*1024);sig=read_limited(s,16384);pub=read_limited(p,65536)
        if sha(pub)!=c.get("public_key_sha256"):raise ValueError("compliance public key pin mismatch")
        # Verify exact bytes read into our process; don't reopen a mutable path.
        import tempfile,os
        with tempfile.TemporaryDirectory() as d:
            for n,b in (("manifest",raw),("signature",sig),("pub",pub)):
                q=Path(d)/n;q.write_bytes(b);os.chmod(q,0o600)
            r=subprocess.run(["openssl","dgst","-sha256","-verify",str(Path(d)/"pub"),"-signature",str(Path(d)/"signature"),str(Path(d)/"manifest")],capture_output=True,timeout=10)
            if r.returncode:raise ValueError("invalid review signature")
        obj=cls(mode,strict_json(raw),sha(raw),c.get("market"))
        if c.get("hub_image")!=obj.manifest["hub_image"] or c.get("worker_image")!=obj.manifest["worker_image"]:raise ValueError("configuration image digest differs from reviewed release")
        obj.ensure_valid(time.time() if now is None else now)
        return obj
    def ensure_valid(self,now):
        if self.mode=="commercial" and (not date_ok(self.manifest.get("expires_at"),now) or not evidence(self.manifest.get("distribution_review"),now) or not fto_evidence(self.manifest.get("market_fto_reviews",{}).get(self.market),now)):raise BrokerError("commercial distribution or target-market FTO review expired, future-dated or missing")
    def feature(self,name,now):
        if self.mode=="development":return True
        try:self.ensure_valid(now)
        except BrokerError:return False
        return evidence(self.manifest.get("features",{}).get(name),now)
    def _device_policy(self,uuid,policy,now):
        self.ensure_valid(now)
        entry=self.manifest.get("devices",{}).get(uuid)
        if not isinstance(entry,dict) or not evidence(entry,now):raise BrokerError("device authorization absent or expired")
        model=entry.get("model")
        if not isinstance(model,str) or not model or re.search(r"geforce|titan",model,re.I):raise BrokerError("consumer GPU excluded from commercial policy")
        if entry.get("deployment")!="customer_authorized_datacenter" or not isinstance(entry.get("driver"),str) or not entry["driver"] or not isinstance(entry.get("driver_license_ref"),str) or not entry["driver_license_ref"]:raise BrokerError("data-center software authorization evidence required")
        if entry.get("engine_revision")!=policy.engine_revision or policy.engine_revision=="unversioned" or entry.get("runtime_image")!=self.manifest["worker_image"] or policy.runtime_image!=self.manifest["worker_image"]:raise BrokerError("runtime image/version not reviewed")
        if not isinstance(entry.get("profiles"),list) or policy.profile not in entry["profiles"]:raise BrokerError("profile not approved for device")
        if policy.backend=="vllm":
            prof=self.manifest.get("profiles",{}).get(policy.profile)
            if not evidence(prof,now) or not hash_value(prof.get("weights_sha256")) or prof.get("engine_revision")!=policy.engine_revision or not isinstance(prof.get("model_path"),str) or not isinstance(prof.get("license_ref"),str) or not prof["license_ref"]:raise BrokerError("model license or runtime review absent")
        return entry
    def check_device(self,uuid,policy,report,now):
        if self.mode=="development":return
        entry=self._device_policy(uuid,policy,now)
        if not report or report.get("model")!=entry["model"] or report.get("driver")!=entry["driver"]:raise BrokerError("GPU model or driver does not match approval")
    def config_check(self,tenants,workers,approved,retry,now):
        if self.mode!="commercial":return
        self.ensure_valid(now)
        if any(w.backend=="cpu" for w in workers.values()):raise BrokerError("CPU demo forbidden in commercial GPU pool")
        if any(t.routing_mode=="cost_sla" for t in tenants.values()) and not self.feature("cost_sla",now):raise BrokerError("cost/SLA selection requires independent feature review")
        if any(w.max_kv_utilization for w in workers.values()) and not self.feature("kv_gate",now):raise BrokerError("KV admission requires independent feature review")
        if retry and not self.feature("pure_retry",now):raise BrokerError("automatic retry requires independent feature review")
        for k,w in workers.items():
            for uid in approved[k]:self._device_policy(uid,w,now)
    def status(self,now):
        valid=True
        try:self.ensure_valid(now)
        except BrokerError:valid=False
        return {"mode":self.mode,"review_valid":valid if self.mode=="commercial" else False,"review_id":self.manifest.get("review_id"),"reviewer":self.manifest.get("reviewer"),"market":self.market,"expires_at":self.manifest.get("expires_at"),"approved_device_count":len(self.manifest.get("devices",{})),"features":{name:self.feature(name,now) for name in FEATURES},"legal_clearance_verified":False}

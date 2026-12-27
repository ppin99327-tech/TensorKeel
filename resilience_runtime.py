"""Fenced dedicated-serving fault-domain evacuation and reviewed resume.

Executes only durable router gate actions. Never injects a physical fault,
kills a Pod, replays unknown work, or implicitly migrates a GPU process.
"""
import argparse
import copy
import concurrent.futures
import fcntl
import json
import math
import os
import re
import stat
import tempfile
import time
import uuid
from pathlib import Path

from enterprise_resilience import rehearse
from serving_controller import replica_identity
from serving_lifecycle import active_slots, plan_service, sha, validate_spec

SCHEMA="gf-resilience-operation-v1"
PLAN="gf-resilience-plan-v1"
DOMAINS=("node","rack","power_domain","network_domain","site")
MAX_BYTES=16*1024*1024
FRESH=30
CLEARANCE_TTL=900
ID=re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
HASH=re.compile(r"[0-9a-f]{64}\Z")


def need(ok,msg):
    if not ok:raise ValueError(msg)


def ident(v):
    need(isinstance(v,str) and ID.fullmatch(v),"invalid operator identifier")
    return v


def uint(v,n=2**53-1):
    return type(v) is int and 0<=v<=n


def timestamp(v):
    return type(v) in (int,float) and math.isfinite(v) and v>=0


def plan_recovery(spec,topology,selectors,*,controller_id,mode="incident",min_ready=None):
    """Reviewed topology union and advisory surviving service slots, not a migration."""
    s=validate_spec(spec);ident(controller_id);need(mode in ("incident","maintenance"),"invalid recovery mode")
    roster={x["replica"]:x for x in s["slots"]};active=active_slots(s)
    need(type(topology) is list and len(topology)==len(roster),"complete reviewed fault topology required")
    rows={};gpus=set()
    for x in topology:
        need(type(x) is dict and {"replica",*DOMAINS}<=set(x)<= {"replica",*DOMAINS,"gpu_uuid"},"invalid topology fields")
        rid=ident(x["replica"]);need(rid in roster and rid not in rows,"duplicate or unknown topology replica")
        for d in DOMAINS:ident(x[d])
        need(x["node"]==roster[rid]["node"],"topology node differs from reviewed placement")
        if "gpu_uuid" in x:
            try:uid="GPU-"+str(uuid.UUID(x["gpu_uuid"].removeprefix("GPU-")))
            except (ValueError,AttributeError):raise ValueError("invalid independently reviewed GPU UUID") from None
            need(uid==x["gpu_uuid"] and uid not in gpus,"noncanonical or duplicate GPU UUID");gpus.add(uid)
        rows[rid]=copy.deepcopy(x)
    need(type(selectors) is list and 1<=len(selectors)<=128,"bounded nonempty domain selectors required")
    selectors=sorted(selectors,key=lambda x:(x["kind"],x["value"]));seen=set();affected=set()
    for x in selectors:
        need(type(x) is dict and set(x)=={"kind","value"} and x["kind"] in (*DOMAINS,"replica","gpu_uuid"),"invalid selector")
        v=ident(x["value"]);k=x["kind"];need((k,v) not in seen,"duplicate selector");seen.add((k,v))
        matches={rid for rid,r in rows.items() if r.get(k)==v}
        need(bool(matches),"unknown reviewed domain selector");affected.update(matches)
    need(bool(affected&active),"no originally active replica in selected fault domains")
    floor=s["min_available"] if min_ready is None else min_ready
    need(uint(floor,128) and s["min_available"]<=floor<=s["replicas"],"invalid recovery minimum")
    # Reuse offline resilience model with logical service slots. We do not
    # represent in-flight requests as restartable workload migrations.
    snapshot={"revision":sha(s),"slots":[{"gpu_id":rid,"profile":s["profile"],"trust_domain":"service-"+s["name"],
        "state":"ready" if rid in active else "offline",**{d:r[d] for d in DOMAINS}} for rid,r in sorted(rows.items())],
        "workloads":[],"reservations":[{"profile":s["profile"],"trust_domain":"service-"+s["name"],"min_ready":floor,"min_free":0}]}
    lab=rehearse(snapshot,[{"name":"selected-union","faults":[{"kind":"gpu_id","value":rid} for rid in sorted(affected)]}])
    surviving=active-affected
    plan={"schema":PLAN,"spec":s,"controller_id":controller_id,"mode":mode,"min_ready":floor,
          "topology":[rows[r] for r in sorted(rows)],"topology_sha256":sha([rows[r] for r in sorted(rows)]),
          "selectors":selectors,"affected":sorted(affected),"originally_active":sorted(active&affected),
          "survivors":sorted(surviving),"capacity_floor_predicted":len(surviving)>=floor,
          "rehearsal":lab["scenarios"][0],
          "scope":"logical dedicated service replica evacuation; gate deny/activate only; no Pod mutation or physical failure injection"}
    plan["plan_sha256"]=sha(plan)
    return plan


def validate_plan(p):
    expected=plan_recovery(p["spec"],p["topology"],p["selectors"],controller_id=p["controller_id"],
                           mode=p["mode"],min_ready=p["min_ready"])
    need(expected==p,"recovery plan digest or content changed")
    return expected


def initialize(plan,*,operator,confirm_plan_sha256,mode="operator",now=None):
    p=validate_plan(plan);ident(operator);now=time.time() if now is None else now
    need(mode in ("operator","fixture") and timestamp(now) and p["plan_sha256"]==confirm_plan_sha256,"explicit reviewed recovery plan required")
    need(p["mode"]=="incident" or p["capacity_floor_predicted"],"planned maintenance violates capacity floor")
    return {"schema":SCHEMA,"plan":p,"operator":operator,"mode":mode,"revision":0,"fence":0,
            "phase":"fencing","issued":None,"denied":{},"resumed":{},"clearance":None,
            "last_observed_at":None,"last_observation_summary":None,"created_at":now,"events":[],"hold":None}


def validate_state(s):
    need(type(s) is dict and set(s)=={"schema","plan","operator","mode","revision","fence","phase","issued",
       "denied","resumed","clearance","last_observed_at","last_observation_summary","created_at","events","hold"} and s["schema"]==SCHEMA,
       "invalid recovery journal")
    validate_plan(s["plan"]);ident(s["operator"])
    need(s["mode"] in ("operator","fixture") and s["phase"] in ("fencing","draining","fenced","resuming","complete","hold")
         and uint(s["revision"]) and uint(s["fence"]) and timestamp(s["created_at"])
         and (s["last_observed_at"] is None or timestamp(s["last_observed_at"])),"invalid recovery state")
    for k in ("denied","resumed"):
        need(type(s[k]) is dict and set(s[k])<=set(s["plan"]["affected"]) and all(uint(v) for v in s[k].values()),"invalid gate journal")
    if s["issued"] is not None:
        i=s["issued"];need(type(i) is dict and i.get("fence")==s["fence"] and i.get("verb") in ("deny","activate") and i.get("replica") in s["plan"]["affected"] and ID.fullmatch(i.get("action_id","")),"invalid issued marker")
    need(s["last_observation_summary"] is None or type(s["last_observation_summary"]) is dict,"invalid observation summary")
    need(type(s["events"]) is list and len(s["events"])<=512,"bounded evidence required")
    return copy.deepcopy(s)


def validate_observation(s,o,now):
    need(type(o) is dict and set(o)=={"source","observed_at","plan_sha256","dependencies","replicas"},"invalid recovery observation")
    need(o["source"]==("fixture" if s["mode"]=="fixture" else "operator_actual") and
         o["plan_sha256"]==s["plan"]["plan_sha256"] and timestamp(o["observed_at"]) and 0<=now-o["observed_at"]<=FRESH,
         "stale, wrong-plan or wrong-source observation")
    dep=o["dependencies"];need(type(dep) is dict and set(dep)=={"ledger_ready","router_observed"} and all(type(v) is bool for v in dep.values()),"invalid dependency health")
    spec=s["plan"]["spec"];all_ids={x["replica"] for x in spec["slots"]}
    need(type(o["replicas"]) is dict and set(o["replicas"])==all_ids,"incomplete gate observations")
    for rid,r in o["replicas"].items():
        need(type(r) is dict and set(r)=={"identity_sha256","controller_id","approved","identity_verified","ready",
             "healthy","private_service","admission","gate_revision","gate_fence","inflight","uncertain","apply_intent"},
             "invalid replica observation")
        need(r["identity_sha256"]==replica_identity(spec,rid) and r["controller_id"]==s["plan"]["controller_id"]
             and all(type(r[k]) is bool for k in ("approved","identity_verified","ready","healthy","private_service","apply_intent"))
             and all(uint(r[k]) for k in ("gate_revision","gate_fence","inflight","uncertain"))
             and r["admission"] in ("active","inactive","draining","applying"),"wrong replica identity or invalid gate state")
    return o


def healthy(r):
    return r["approved"] and r["identity_verified"] and r["ready"] and r["healthy"] and r["private_service"] and not r["apply_intent"]


def add_event(s,now,kind,reason,replica=None):
    s["events"]=(s["events"]+[{"at":now,"event":kind,"reason":reason,"replica":replica}])[-512:]


def hold(s,now,reason):
    s["phase"]="hold";s["hold"]={"at":now,"reason":reason};add_event(s,now,"hold",reason)


def review_clearance(s,evidence,*,operator,confirm_plan_sha256,now):
    expired=s["phase"]=="hold" and (s["hold"] or {}).get("reason")=="fault_clearance_expired" and s["issued"] is None
    need((s["phase"]=="fenced" or expired) and s["issued"] is None and confirm_plan_sha256==s["plan"]["plan_sha256"],"not completely fenced or wrong plan")
    ident(operator)
    need(type(evidence) is dict and set(evidence)=={"observed_at","plan_sha256","selectors","dependency_review_sha256","faults_cleared","dependencies_verified"},
         "invalid operator recovery evidence")
    need(timestamp(evidence["observed_at"]) and 0<=now-evidence["observed_at"]<=CLEARANCE_TTL and
         evidence["plan_sha256"]==confirm_plan_sha256 and evidence["selectors"]==s["plan"]["selectors"]
         and HASH.fullmatch(evidence["dependency_review_sha256"]) and evidence["faults_cleared"] is True
         and evidence["dependencies_verified"]=={"database":True,"storage":True,"network":True,"gpu":True,"model":True},
         "fault-clear or dependency evidence not complete/current")
    s["clearance"]={"operator":operator,**copy.deepcopy(evidence)};s["phase"]="resuming";s["hold"]=None
    add_event(s,now,"resume_armed","operator reviewed fault clearance and dependency evidence")


def next_action(s,obs,now):
    if s["phase"] in ("hold","complete"):return None,s["phase"]
    if s["issued"] is not None:
        hold(s,now,"previous_gate_action_uncertain");return None,"hold"
    try:o=validate_observation(s,obs,now)
    except (ValueError,KeyError,TypeError):return None,"invalid_observation"
    if s["last_observed_at"] is not None and o["observed_at"]<=s["last_observed_at"]:return None,"duplicate_observation"
    s["last_observed_at"]=o["observed_at"]
    plan=s["plan"];rows=o["replicas"]
    surviving=sum(healthy(rows[r]) and rows[r]["admission"]=="active" for r in plan["survivors"])
    s["last_observation_summary"]={"observed_at":o["observed_at"],"dependencies":o["dependencies"],
        "affected_count":len(plan["affected"]),"surviving_healthy_active":surviving,
        "affected_active":sum(rows[r]["admission"]=="active" for r in plan["affected"]),
        "affected_inflight":sum(rows[r]["inflight"] for r in plan["affected"]),
        "affected_uncertain":sum(rows[r]["uncertain"] for r in plan["affected"]),
        "affected_apply_intents":sum(rows[r]["apply_intent"] for r in plan["affected"]),
        "capacity_floor_satisfied":surviving>=plan["min_ready"]}
    if not o["dependencies"]["ledger_ready"]:return None,"ledger_unavailable_no_confirmed_gate_change"
    # Maintenance never proceeds if healthy unaffected capacity falls below
    # the reviewed floor. Emergency incident fencing prioritizes denial.
    if plan["mode"]=="maintenance" and s["phase"]=="fencing" and surviving<plan["min_ready"]:
        return None,"maintenance_capacity_guard"
    if s["phase"]=="fencing":
        target=None
        for rid in plan["affected"]:
            r=rows[rid]
            if r["admission"]=="active":target=rid;break
            if r["admission"] in ("inactive","draining"):
                s["denied"].setdefault(rid,r["gate_fence"])
        if target is not None:return issue(s,o,target,"deny",now),"deny_issued"
        s["phase"]="draining";add_event(s,now,"fenced","all affected endpoints currently deny new admission")
    if s["phase"]=="draining":
        for rid in plan["affected"]:
            r=rows[rid]
            if r["admission"]=="active":
                s["phase"]="fencing";return issue(s,o,rid,"deny",now),"deny_issued"
            if r["admission"]=="applying" or r["apply_intent"]:
                return None,"existing_external_apply_unreconciled"
            if r["gate_fence"]<s["denied"].get(rid,0):return None,"gate_observation_not_current"
            if r["inflight"] or r["uncertain"]:return None,"awaiting_durable_receipt_drain"
        s["phase"]="fenced";add_event(s,now,"drained","affected admission denied and no active/uncertain receipts")
        return None,"fenced_awaiting_reviewed_recovery"
    if s["phase"]=="fenced":
        if any(rows[r]["admission"]=="active" for r in plan["affected"]):
            s["phase"]="fencing";add_event(s,now,"refence","unexpected gate activation")
            return None,"refence_required"
        return None,"fenced_awaiting_reviewed_recovery"
    if s["phase"]=="resuming":
        c=s["clearance"]
        if not c or not 0<=now-c["observed_at"]<=CLEARANCE_TTL:
            hold(s,now,"fault_clearance_expired");return None,"hold"
        if not o["dependencies"]["router_observed"]:return None,"router_dependency_unavailable"
        # Do not activate a replica outside the pre-incident active set.
        if any(rows[r]["admission"]=="active" for r in set(plan["affected"])-set(plan["originally_active"])):
            hold(s,now,"unreviewed_replica_became_active");return None,"hold"
        for rid in plan["originally_active"]:
            r=rows[rid]
            if rid in s["resumed"]:
                if r["admission"]!="active" or r["gate_fence"]<s["resumed"][rid] or not healthy(r):
                    hold(s,now,"resumed_replica_not_confirmed_healthy");return None,"hold"
                continue
            # Require actual fresh observation of exact reviewed runtime,
            # zero durable receipts, closed admission, no unresolved apply.
            if not healthy(r) or r["inflight"] or r["uncertain"] or r["admission"] not in ("inactive","draining") or r["gate_fence"]<s["denied"].get(rid,0):
                return None,"awaiting_exact_recovered_replica"
            return issue(s,o,rid,"activate",now),"activate_issued"
        s["phase"]="complete";add_event(s,now,"recovered","all originally active affected endpoints freshly observed healthy/active")
        return None,"complete"
    return None,"no_action"


def issue(s,o,rid,verb,now):
    r=o["replicas"][rid];s["fence"]=max(s["fence"],max(x["gate_fence"] for x in o["replicas"].values()))+1
    p=s["plan"];a={"action_id":uuid.uuid4().hex,"fence":s["fence"],"verb":verb,"replica":rid,
       "identity_sha256":r["identity_sha256"],"plan_sha256":p["plan_sha256"],"expected_revision":r["gate_revision"],"controller_id":p["controller_id"],
       "evidence":{"observed_at":o["observed_at"],"identity_sha256":r["identity_sha256"],"plan_sha256":p["plan_sha256"],"kubernetes_ready":r["ready"],"private_service":r["private_service"]}}
    s["issued"]={"action_id":a["action_id"],"fence":a["fence"],"verb":verb,"replica":rid}
    add_event(s,now,"issued",verb,rid);return a


def acknowledge(s,a,result,now):
    ok=(type(result) is dict and result.get("action_id")==a["action_id"] and result.get("fence")==a["fence"]
        and result.get("outcome")=="confirmed" and type(result.get("receipt")) is dict)
    if ok:
        r=result["receipt"]
        states=("inactive","draining") if a["verb"]=="deny" else ("active",)
        ok=(r.get("state") in states and r.get("replica")==a["replica"] and r.get("controller_id")==a["controller_id"]
            and r.get("identity_sha256")==a["identity_sha256"] and r.get("revision")==a["expected_revision"]+1 and r.get("fence")==a["fence"]
            and uint(r.get("inflight")) and uint(r.get("uncertain")))
    if not ok:hold(s,now,"gate_outcome_uncertain_or_rejected");return "hold"
    rid=a["replica"]
    if a["verb"]=="deny":s["denied"][rid]=a["fence"]
    else:s["resumed"][rid]=a["fence"]
    s["issued"]=None;add_event(s,now,"gate_ack",a["verb"],rid)
    s["events"][-1]["receipt"]={"action_id":a["action_id"],"fence":a["fence"],"revision":r["revision"],
                               "state":r["state"],"inflight":r["inflight"],"uncertain":r["uncertain"]}
    return "gate_ack"


class RecoveryJournal:
    """Single private POSIX operator state file (not distributed controller HA)."""
    def __init__(self,path):self.path=Path(path);self.lock=self.path.with_name(self.path.name+".lock")
    def _lock(self):
        fd=os.open(self.lock,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        try:
            st=os.fstat(fd);need(stat.S_ISREG(st.st_mode) and st.st_uid==os.getuid() and not st.st_mode&0o077,"unsafe lock")
            fcntl.flock(fd,fcntl.LOCK_EX);return fd
        except BaseException:os.close(fd);raise
    def _read(self):
        fd=os.open(self.path,os.O_RDONLY|os.O_NOFOLLOW)
        with os.fdopen(fd,"rb") as f:
            st=os.fstat(f.fileno());need(stat.S_ISREG(st.st_mode) and st.st_uid==os.getuid() and not st.st_mode&0o077,"unsafe recovery journal")
            raw=f.read(MAX_BYTES+1)
        need(len(raw)<=MAX_BYTES,"journal too large")
        return validate_state(json.loads(raw))
    def _write(self,s):
        raw=json.dumps(validate_state(s),sort_keys=True,separators=(",",":"),allow_nan=False).encode();need(len(raw)<=MAX_BYTES,"journal too large")
        fd,p=tempfile.mkstemp(prefix=".resilience-",dir=self.path.parent)
        try:
            with os.fdopen(fd,"wb") as f:f.write(raw);f.flush();os.fsync(f.fileno())
            os.replace(p,self.path);d=os.open(self.path.parent,os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(d)
            finally:os.close(d)
        finally:
            if os.path.exists(p):os.unlink(p)
    def initialize(self,state):
        fd=self._lock()
        try:
            need(not self.path.exists() and not self.path.is_symlink(),"journal already initialized");self._write(state);return state
        finally:os.close(fd)
    def read(self):
        fd=self._lock()
        try:return self._read()
        finally:os.close(fd)
    def arm_resume(self,evidence,*,operator,confirm_plan_sha256,expected_revision,now=None):
        now=time.time() if now is None else now;fd=self._lock()
        try:
            s=self._read();need(s["revision"]==expected_revision,"revision conflict")
            review_clearance(s,evidence,operator=operator,confirm_plan_sha256=confirm_plan_sha256,now=now)
            s["revision"]+=1;self._write(s);return s
        finally:os.close(fd)
    def reconcile_hold(self,obs,*,operator,confirm_plan_sha256,expected_revision,now=None):
        """Confirm a previously uncertain gate result from fresh durable state.
        Never retries it, and never repairs engine state automatically."""
        now=time.time() if now is None else now;ident(operator);fd=self._lock()
        try:
            s=self._read();need(s["revision"]==expected_revision and s["phase"]=="hold" and s["issued"] is not None,
                               "no matching held gate intent")
            need(confirm_plan_sha256==s["plan"]["plan_sha256"],"wrong reviewed plan")
            o=validate_observation(s,obs,now)
            need(o["dependencies"]["ledger_ready"] and (s["last_observed_at"] is None or o["observed_at"]>s["last_observed_at"]),
                 "fresh ledger recovery observation required")
            a=s["issued"];r=o["replicas"][a["replica"]]
            need(r["gate_fence"]>=a["fence"] and not r["apply_intent"],"held mutation not durably resolved")
            if a["verb"]=="deny":
                need(r["admission"] in ("inactive","draining"),"denial not established")
                s["denied"][a["replica"]]=r["gate_fence"];s["phase"]="fencing"
            else:
                need(r["admission"]=="active" and healthy(r),"activation not established")
                s["resumed"][a["replica"]]=r["gate_fence"];s["phase"]="resuming"
            s["fence"]=max(s["fence"],r["gate_fence"]);s["last_observed_at"]=o["observed_at"];s["issued"]=None;s["hold"]=None
            add_event(s,now,"operator_reconciled","previous gate result observed",a["replica"])
            s["revision"]+=1;self._write(s);return s
        finally:os.close(fd)
    def tick(self,obs,adapter,*,expected_revision=None,now=None):
        now=time.time() if now is None else now;need(timestamp(now),"invalid time");fd=self._lock()
        try:
            s=self._read();need(expected_revision is None or expected_revision==s["revision"],"revision conflict")
            a,reason=next_action(s,obs,now);s["revision"]+=1;self._write(s)
            if a:
                try:r=adapter(a)
                except Exception:r=None
                reason=acknowledge(s,a,r,now);s["revision"]+=1;self._write(s)
            return {"reason":reason,"state":s,"action":a}
        finally:os.close(fd)


class OperatorRuntime:
    """Reviewed real Kube/serving runtime observation and durable gate actions only."""
    def __init__(self,plane,plan,*,context,namespace,pool_review_sha256,execute=False,runner=None,probe=None):
        from serving_runtime import KubeServingRuntime
        self.plan=validate_plan(plan);self.plane=plane;self.execute=execute
        self.runtime=KubeServingRuntime(plane,context=context,namespace=namespace,pool_review_sha256=pool_review_sha256,execute=execute,runner=runner,probe=probe)
        self.base=plan_service(plan["spec"])
        for s in plan["spec"]["slots"]:self.runtime._spec(self.base,s["replica"])
    def observe(self):
        roster=[x["replica"] for x in self.plan["spec"]["slots"]]
        started=time.monotonic()
        try:items=self.runtime._snapshot()
        except Exception:items=None
        # Loss of K8s observer cannot prevent a durable incident gate denial.
        # It never authorizes recovery, since no exact healthy Pod is proven.
        try:probes={x["id"]:x for x in self.plane.router.refresh_health(roster,timeout_seconds=5)};router_observed=True
        except Exception:probes={};router_observed=False
        def one(rid):
            gate=self.plane.gate_status(rid)
            try:obs=self.runtime.observe_plan_replica(self.base,rid,items) if items is not None else {"state":"unknown"}
            except Exception:obs={"state":"unknown"}
            ready=obs.get("state")=="ready";verified=ready and obs.get("model_identity_verified") is True
            return rid,{"identity_sha256":gate["identity_sha256"],"controller_id":gate["controller_id"],
                 "approved":gate["identity_sha256"]==replica_identity(self.plan["spec"],rid),
                 "identity_verified":verified,"ready":ready,"healthy":bool(verified and probes.get(rid,{}).get("healthy")),
                 "private_service":obs.get("private_service") is True,"admission":gate["state"],"gate_revision":gate["revision"],
                 "gate_fence":gate["fence"],"inflight":gate["inflight"],"uncertain":gate["uncertain"],"apply_intent":bool(gate.get("apply_intent"))}
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16,len(roster))) as executor:
            rows=dict(executor.map(one,roster))
        need(time.monotonic()-started<=25,"recovery observations exceed fresh action window")
        return {"source":"operator_actual","observed_at":time.time(),"plan_sha256":self.plan["plan_sha256"],
                "dependencies":{"ledger_ready":self.plane.ready(),"router_observed":router_observed},"replicas":rows}
    def __call__(self,a):
        need(self.execute is True and a["plan_sha256"]==self.plan["plan_sha256"] and a["replica"] in self.plan["affected"],"explicit reviewed live gate action required")
        need(0<=time.time()-a["evidence"]["observed_at"]<=FRESH,"stale gate action")
        self.runtime._spec(self.base,a["replica"])
        if a["verb"]=="activate":
            need(a["replica"] in self.plan["originally_active"] and self.plane.ready(),"unreviewed resume")
            o=self.runtime.observe_plan_replica(self.base,a["replica"])
            need(o["state"]=="ready" and o["model_identity_verified"] is True and o["private_service"] is True,"fresh exact recovered model identity required")
            a=copy.deepcopy(a);a["evidence"]={"observed_at":o["observed_at"],"identity_sha256":a["identity_sha256"],
              "plan_sha256":a["plan_sha256"],"kubernetes_ready":True,"private_service":True}
        return self.plane.gate(a)


def read(path):
    with open(path,"rb") as f:raw=f.read(MAX_BYTES+1)
    need(len(raw)<=MAX_BYTES,"input too large")
    return json.loads(raw)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest="cmd",required=True)
    a=sub.add_parser("plan");a.add_argument("spec");a.add_argument("topology");a.add_argument("selectors");a.add_argument("--controller-id",required=True);a.add_argument("--mode",choices=("incident","maintenance"),default="incident");a.add_argument("--min-ready",type=int)
    a=sub.add_parser("init");a.add_argument("store");a.add_argument("plan");a.add_argument("--operator",required=True);a.add_argument("--confirm-plan-sha256",required=True);a.add_argument("--fixture",action="store_true")
    a=sub.add_parser("status");a.add_argument("store")
    a=sub.add_parser("arm-resume");a.add_argument("store");a.add_argument("evidence");a.add_argument("--operator",required=True);a.add_argument("--confirm-plan-sha256",required=True);a.add_argument("--expected-revision",type=int,required=True)
    a=sub.add_parser("reconcile");a.add_argument("store");a.add_argument("observation");a.add_argument("--operator",required=True);a.add_argument("--confirm-plan-sha256",required=True);a.add_argument("--expected-revision",type=int,required=True)
    a=sub.add_parser("tick");a.add_argument("store");a.add_argument("--serving-config",required=True);a.add_argument("--postgres-env",required=True);a.add_argument("--context",required=True);a.add_argument("--namespace",required=True);a.add_argument("--pool-review-sha256",required=True);a.add_argument("--execute",action="store_true");a.add_argument("--confirm-plan-sha256")
    v=p.parse_args(argv)
    try:
        if v.cmd=="plan":r=plan_recovery(read(v.spec),read(v.topology),read(v.selectors),controller_id=v.controller_id,mode=v.mode,min_ready=v.min_ready)
        elif v.cmd=="init":r=RecoveryJournal(v.store).initialize(initialize(read(v.plan),operator=v.operator,confirm_plan_sha256=v.confirm_plan_sha256,mode="fixture" if v.fixture else "operator"))
        elif v.cmd=="status":r=RecoveryJournal(v.store).read()
        elif v.cmd=="arm-resume":r=RecoveryJournal(v.store).arm_resume(read(v.evidence),operator=v.operator,confirm_plan_sha256=v.confirm_plan_sha256,expected_revision=v.expected_revision)
        elif v.cmd=="reconcile":r=RecoveryJournal(v.store).reconcile_hold(read(v.observation),operator=v.operator,confirm_plan_sha256=v.confirm_plan_sha256,expected_revision=v.expected_revision)
        else:
            from serving_plane import ServingPlane
            store=RecoveryJournal(v.store);s=store.read();need(s["mode"]=="operator","operator runtime cannot execute fixture")
            cfg=read(v.serving_config);dsn=os.environ.get(v.postgres_env);need(dsn,"explicit dedicated PostgreSQL DSN required")
            if v.execute:need(v.confirm_plan_sha256==s["plan"]["plan_sha256"],"explicit plan confirmation required")
            plane=ServingPlane(cfg,cfg["tenant_policies"],pg_dsn=dsn)
            try:
                runtime=OperatorRuntime(plane,s["plan"],context=v.context,namespace=v.namespace,pool_review_sha256=v.pool_review_sha256,execute=v.execute)
                obs=runtime.observe()
                r=store.tick(obs,runtime,expected_revision=s["revision"]) if v.execute else {"scope":"read_only_observation","observation":obs}
            finally:plane.close()
        print(json.dumps(r,indent=2));return 0
    except (ValueError,OSError,KeyError,TypeError,AttributeError):p.error("invalid recovery plan, observation, state or operator prerequisites")


if __name__=="__main__":raise SystemExit(main())

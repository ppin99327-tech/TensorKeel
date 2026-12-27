"""Serial persistent autoscaling for reviewed dedicated NVIDIA model services.

One operator-owned POSIX controller per service. Durable intent is written
before each side effect; an ambiguous result or crash never auto-retries.
Router callbacks must use the durable admission ledger, not local counters.
"""
import argparse
import copy
import fcntl
import json
import math
import os
import stat
import tempfile
import time
import uuid
from pathlib import Path

from serving_autoscale import recommend
from serving_lifecycle import (active_slots, apply_service, deployment_name,
                               plan_service, runtime_sha, sha, validate_spec, validate_state)

SCHEMA="gf-serving-controller-v1"
MAX_BYTES=16*1024*1024
MAX_EVENTS=64
MAX_AGE=120
WAVE_TIMEOUT=1800
POLICY_KEYS={"min_replicas","max_replicas","queue_high","queue_low","consecutive","cooldown_s"}
ADMISSIONS={"active","inactive","disabled","draining"}
INACTIVE={"inactive","disabled","draining"}
PHASES={"apply_start","wait_ready","activate","wait_active","deny","wait_drain","apply_stop","wait_stopped","stop_gate","wait_inactive"}


def need(test,message):
    if not test:raise ValueError(message)


def uint(v,limit=1000000):
    return type(v) is int and 0<=v<=limit


def num(v):
    return type(v) in (int,float) and math.isfinite(v) and v>=0


def current(state):
    return state["lifecycle"]["history"][-1]["spec"]


def replica_identity(spec,replica):
    """Review identity; callback must independently verify actual TLS/model/image."""
    s=validate_spec(spec)
    slot=next((x for x in s["slots"] if x["replica"]==replica),None)
    need(slot is not None,"replica not in reviewed roster")
    return sha({"runtime_sha256":runtime_sha(s),"replica":replica,"node":slot["node"],
                "origin":f"https://{deployment_name(s,slot)}.{s['namespace']}.svc:8443",
                "artifact_id":s["artifact"]["id"],"profile":s["profile"],"image":s["image"],
                "tls_secret":slot["tls_secret"],"api_token_secret":slot["api_token_secret"],"api_token_key":slot["api_token_key"]})


def new_controller(lifecycle,policy,*,controller_id=None,mode="operator",now=None):
    lifecycle=validate_state(lifecycle);now=time.time() if now is None else now
    need(mode in ("operator","fixture") and num(now),"invalid controller mode/time")
    need(type(policy) is dict and set(policy) in (POLICY_KEYS,POLICY_KEYS|{"last_scale_at"}),"invalid controller policy")
    p={k:policy[k] for k in POLICY_KEYS};last=policy.get("last_scale_at",0)
    # Reuse the independently validated bounded recommendation policy.
    recommend(lifecycle,[],{**p,"last_scale_at":last},now)
    n=lifecycle["history"][-1]["spec"]["replicas"]
    controller_id=controller_id or lifecycle["history"][-1]["spec"]["name"]
    need(isinstance(controller_id,str) and 0<len(controller_id)<=128 and all(c.isalnum() or c in "_.:-" for c in controller_id),"invalid controller ID")
    need(p["min_replicas"]<=n<=p["max_replicas"],"initial replicas outside automatic policy")
    return {"schema":SCHEMA,"mode":mode,"controller_id":controller_id,"revision":0,"fence":0,"lifecycle":lifecycle,"policy":p,
            "last_scale_at":last,"last_observed_at":None,"samples":[],"wave":None,"hold":None,"events":[]}


def validate_controller(s):
    need(type(s) is dict and set(s)=={"schema","mode","controller_id","revision","fence","lifecycle","policy",
        "last_scale_at","last_observed_at","samples","wave","hold","events"} and s["schema"]==SCHEMA,
        "invalid controller state")
    need(isinstance(s["controller_id"],str) and 0<len(s["controller_id"])<=128,"invalid controller ID")
    need(s["mode"] in ("operator","fixture") and uint(s["revision"],2**53-1) and uint(s["fence"],2**53-1),"invalid controller revision")
    lifecycle=validate_state(s["lifecycle"])
    need(type(s["policy"]) is dict and set(s["policy"])==POLICY_KEYS,"invalid stored policy")
    need(num(s["last_scale_at"]) and (s["last_observed_at"] is None or num(s["last_observed_at"])),"invalid controller clock")
    recommend(lifecycle,[],{**s["policy"],"last_scale_at":s["last_scale_at"]},s["last_scale_at"])
    need(type(s["samples"]) is list and len(s["samples"])<=12 and type(s["events"]) is list and len(s["events"])<=MAX_EVENTS,"invalid bounded history")
    for sample in s["samples"]:
        need(type(sample) is dict and set(sample)=={"observed_at","generation","healthy","running","waiting"}
             and num(sample["observed_at"]) and uint(sample["generation"],10000)
             and all(uint(sample[k]) for k in ("healthy","running","waiting")),"invalid sample history")
    w=s["wave"]
    if w is not None:
        need(type(w) is dict and set(w)=={"id","direction","phase","replica","target_state","plan_sha256","identity_sha256",
                                           "started_at","deadline_at","issued","gate_fence","receipt"},"invalid wave")
        target=validate_state(w["target_state"]);old=current(s);new=target["history"][-1]["spec"]
        need(target["generation"]==lifecycle["generation"]+1 and target["history"][:-1]==lifecycle["history"],
             "invalid target history")
        plan=plan_service(new,old)
        need(plan["plan_sha256"]==w["plan_sha256"] and w["identity_sha256"]==replica_identity(new,w["replica"]),
             "wave review mismatch")
        a=next((x for x in plan["actions"] if x["replica"]==w["replica"]),None)
        need(w["phase"] in PHASES and w["direction"] in ("up","down") and a and
             a["action"]==("start" if w["direction"]=="up" else "stop") and
             new["replicas"]-old["replicas"]==(1 if w["direction"]=="up" else -1),
             "wave action mismatch")
        need(num(w["started_at"]) and w["deadline_at"]==w["started_at"]+WAVE_TIMEOUT and uint(w["gate_fence"],2**53-1),"invalid wave timing")
        if w["issued"] is not None:
            i=w["issued"];need(type(i) is dict and i.get("fence")==s["fence"] and i.get("action_id") and i.get("verb") in ("apply","deny","activate","stop"),"invalid issued action")
    if s["hold"] is not None:need(type(s["hold"]) is dict and isinstance(s["hold"].get("reason"),str),"invalid hold")
    return copy.deepcopy(s)


def observation(state,obs,now):
    """Strict observation contract: actual mode accepts operator observer only."""
    need(type(obs) is dict and set(obs)=={"source","observed_at","generation","waiting","running","replicas"},"invalid observation schema")
    need(obs["source"]==("fixture" if state["mode"]=="fixture" else "operator_actual"),"observation provenance mismatch")
    need(num(obs["observed_at"]) and 0<=now-obs["observed_at"]<=MAX_AGE and obs["generation"]==state["lifecycle"]["generation"],
         "stale or wrong-generation observation")
    need(uint(obs["waiting"]) and uint(obs["running"]),"invalid queue observation")
    spec=current(state);roster={x["replica"] for x in spec["slots"]}
    need(type(obs["replicas"]) is dict and set(obs["replicas"])==roster,"incomplete replica observations")
    for rid,r in obs["replicas"].items():
        need(type(r) is dict and set(r)=={"approved","identity_sha256","identity_verified","healthy","kubernetes_desired",
             "kubernetes_ready","private_service","admission","inflight","uncertain","gate_fence","gate_revision","controller_id"},"invalid replica observation")
        need(all(type(r[x]) is bool for x in ("approved","identity_verified","healthy","private_service"))
             and all(uint(r[x],1) for x in ("kubernetes_desired","kubernetes_ready"))
             and r["admission"] in ADMISSIONS and uint(r["inflight"]) and uint(r["uncertain"])
             and uint(r["gate_fence"],2**53-1) and uint(r["gate_revision"],2**53-1)
             and r["controller_id"]==state["controller_id"] and r["identity_sha256"]==replica_identity(spec,rid),"replica identity or observed state mismatch")
    return obs


def stable(spec,obs):
    active=active_slots(spec)
    for rid,r in obs["replicas"].items():
        if not r["approved"] or r["identity_sha256"]!=replica_identity(spec,rid):return False
        if rid in active:
            if not (r["healthy"] and r["identity_verified"] and r["private_service"] and r["kubernetes_desired"]==r["kubernetes_ready"]==1 and r["admission"]=="active"):return False
        elif r["kubernetes_desired"]!=0 or r["kubernetes_ready"]!=0 or r["admission"] not in INACTIVE or r["inflight"] or r["uncertain"]:return False
    return True


def event(s,now,kind,reason):
    s["events"]=(s["events"]+[{"at":now,"event":kind,"reason":reason}])[-MAX_EVENTS:]


def hold(s,now,reason):
    s["hold"]={"at":now,"reason":reason};s["samples"]=[]
    event(s,now,"hold",reason)


def next_step(s,obs,now):
    """Pure decision step returns mutated state and action intent or None."""
    if s["hold"] is not None:return None,"manual_hold"
    w=s["wave"]
    if w and w["issued"] is not None:
        hold(s,now,"previous_action_outcome_unconfirmed")
        return None,"manual_hold"
    if w and now>w["deadline_at"]:
        hold(s,now,"wave_deadline_exceeded")
        return None,"manual_hold"
    # Invalid or replayed observations cannot justify any side effect.
    try:obs=observation(s,obs,now)
    except (ValueError,KeyError,TypeError):
        return None,"invalid_observation"
    prev=s["last_observed_at"]
    if prev is not None and obs["observed_at"]<=prev:return None,"duplicate_or_old_observation"
    s["last_observed_at"]=obs["observed_at"]
    if w is None:
        spec=current(s)
        if not stable(spec,obs):
            s["samples"]=[]
            return None,"unhealthy_or_reconcile_required"
        sample={"observed_at":obs["observed_at"],"generation":obs["generation"],"healthy":spec["replicas"],
                "waiting":obs["waiting"],"running":obs["running"]}
        if s["samples"] and sample["observed_at"]-s["samples"][-1]["observed_at"]<5:
            return None,"sample_interval"
        s["samples"]=(s["samples"]+[sample])[-s["policy"]["consecutive"]:]
        try:rec=recommend(s["lifecycle"],s["samples"],{**s["policy"],"last_scale_at":s["last_scale_at"]},now)
        except ValueError:
            hold(s,now,"policy_or_history_requires_review");return None,"manual_hold"
        if rec["plan"] is None:return None,rec["reason"]
        action=next(a for a in rec["plan"]["actions"] if a["action"] in ("start","stop"))
        direction="up" if action["action"]=="start" else "down"
        rid=action["replica"];r=obs["replicas"][rid]
        if direction=="up" and not (r["approved"] and r["admission"] in INACTIVE and not r["inflight"] and not r["uncertain"]):
            return None,"inactive_replica_not_admissible"
        # Fence must exceed the durable router fence, even after controller
        # reinitialization (which is operator-approved and separately audited).
        s["fence"]=max(s["fence"],max(x["gate_fence"] for x in obs["replicas"].values()))
        w={"id":uuid.uuid4().hex,"direction":direction,"phase":"apply_start" if direction=="up" else "deny",
           "replica":rid,"target_state":rec["desired_state"],"plan_sha256":rec["plan"]["plan_sha256"],
           "identity_sha256":replica_identity(spec,rid),"started_at":now,"deadline_at":now+WAVE_TIMEOUT,
           "issued":None,"gate_fence":0,"receipt":None}
        s["wave"]=w;s["samples"]=[];event(s,now,"wave_started",direction)
    r=obs["replicas"][w["replica"]]
    # Scale-up never exposes candidate until deployment, TLS and exact engine
    # identity verified. Scale-down never stops while any durable receipt or
    # ambiguous request remains, even after router has denied new admissions.
    if not r["approved"]:
        hold(s,now,"replica_approval_revoked");return None,"manual_hold"
    phase=w["phase"]
    old=current(s);new=w["target_state"]["history"][-1]["spec"]
    others=active_slots(old)-{w["replica"]}
    if any(not (obs["replicas"][rid]["approved"] and obs["replicas"][rid]["healthy"] and
            obs["replicas"][rid]["identity_verified"] and obs["replicas"][rid]["private_service"] and obs["replicas"][rid]["kubernetes_desired"]==
            obs["replicas"][rid]["kubernetes_ready"]==1 and obs["replicas"][rid]["admission"]=="active")
           for rid in others):
        hold(s,now,"other_replica_unhealthy");return None,"manual_hold"
    if phase=="wait_ready":
        if r["admission"] not in INACTIVE or r["inflight"] or r["uncertain"]:
            hold(s,now,"new_replica_admitted_before_acceptance");return None,"manual_hold"
        if not (r["kubernetes_desired"]==r["kubernetes_ready"]==1 and r["healthy"] and r["identity_verified"] and r["private_service"]):
            return None,"waiting_for_reviewed_engine"
        phase=w["phase"]="activate"
    elif phase=="wait_active":
        if r["admission"]=="active" and r["gate_fence"]>=w["gate_fence"] and r["healthy"] and r["identity_verified"] and r["private_service"] and r["kubernetes_desired"]==r["kubernetes_ready"]==1:
            if stable(new,obs):
                s["lifecycle"]=w["target_state"];s["last_scale_at"]=now;s["wave"]=None;s["samples"]=[]
                event(s,now,"wave_complete","up");return None,"scale_complete"
            hold(s,now,"post_activation_reconcile_required");return None,"manual_hold"
        return None,"waiting_for_durable_activation"
    elif phase=="wait_drain":
        if r["admission"] not in INACTIVE or r["gate_fence"]<w["gate_fence"]:
            return None,"waiting_for_durable_deny"
        if r["inflight"] or r["uncertain"]:return None,"waiting_for_durable_inflight_drain"
        phase=w["phase"]="apply_stop"
    elif phase=="wait_stopped":
        if r["admission"] not in INACTIVE or r["inflight"] or r["uncertain"] or r["gate_fence"]<w["gate_fence"]:
            hold(s,now,"admission_or_receipt_changed_after_stop");return None,"manual_hold"
        if r["kubernetes_desired"]==r["kubernetes_ready"]==0:
            phase=w["phase"]="stop_gate"
        else:return None,"waiting_for_engine_stop"
    elif phase=="wait_inactive":
        if r["admission"] in ("inactive","disabled") and r["gate_fence"]>=w["gate_fence"] and not r["inflight"] and not r["uncertain"] and r["kubernetes_desired"]==r["kubernetes_ready"]==0:
            if stable(new,obs):
                s["lifecycle"]=w["target_state"];s["last_scale_at"]=now;s["wave"]=None;s["samples"]=[]
                event(s,now,"wave_complete","down");return None,"scale_complete"
            hold(s,now,"post_stop_reconcile_required");return None,"manual_hold"
        return None,"waiting_for_durable_stop"
    if phase=="apply_start":
        if not (r["kubernetes_desired"]==r["kubernetes_ready"]==0 and r["admission"] in INACTIVE and not r["inflight"] and not r["uncertain"]):
            hold(s,now,"inactive_replica_changed");return None,"manual_hold"
    elif phase=="activate":
        if not (r["admission"] in INACTIVE and r["kubernetes_desired"]==r["kubernetes_ready"]==1 and r["healthy"] and r["identity_verified"] and r["private_service"] and not r["inflight"] and not r["uncertain"]):
            hold(s,now,"activation_precondition_changed");return None,"manual_hold"
    elif phase=="apply_stop":
        if not (r["admission"] in INACTIVE and r["gate_fence"]>=w["gate_fence"] and not r["inflight"] and not r["uncertain"]):
            hold(s,now,"stop_precondition_changed");return None,"manual_hold"
        if len(others)<new["min_available"]:
            hold(s,now,"minimum_available_violated");return None,"manual_hold"
    elif phase=="stop_gate":
        if not (r["admission"] in INACTIVE and not r["inflight"] and not r["uncertain"] and r["kubernetes_desired"]==r["kubernetes_ready"]==0):
            hold(s,now,"stop_gate_precondition_changed");return None,"manual_hold"
    if now-obs["observed_at"]>30:return None,"awaiting_fresh_action_observation"
    verb={"apply_start":"apply","apply_stop":"apply","deny":"deny","activate":"activate","stop_gate":"stop"}.get(phase)
    need(verb is not None,"invalid controller action phase")
    s["fence"]=max(s["fence"],r["gate_fence"])+1
    action={"action_id":uuid.uuid4().hex,"wave_id":w["id"],"fence":s["fence"],"verb":verb,"phase":phase,
            "replica":w["replica"],"identity_sha256":w["identity_sha256"],"plan_sha256":w["plan_sha256"],
            "plan":plan_service(new,old),"generation":s["lifecycle"]["generation"],
            "expected_gate_fence":r["gate_fence"],"expected_revision":r["gate_revision"],"controller_id":s["controller_id"],
            "observed_at":obs["observed_at"],"source":obs["source"],
            "evidence":{"observed_at":obs["observed_at"],"identity_sha256":w["identity_sha256"],"plan_sha256":w["plan_sha256"],
                        "kubernetes_ready":r["kubernetes_ready"]==1,"private_service":r["private_service"],
                        "observed_stopped":r["kubernetes_desired"]==r["kubernetes_ready"]==0},
            "drain_receipt":w["receipt"] if phase=="apply_stop" else None}
    w["issued"]={"action_id":action["action_id"],"fence":action["fence"],"verb":verb}
    event(s,now,"issued",phase)
    return action,"action_issued"


def acknowledge(s,action,result,now):
    w=s["wave"]
    valid=(type(result) is dict and set(result)=={"action_id","fence","outcome","receipt"} and result["action_id"]==action["action_id"]
           and result["fence"]==action["fence"] and result["outcome"] in ("confirmed","rejected","uncertain"))
    if valid:
        receipt=result["receipt"]
        if isinstance(receipt,str):valid=0<len(receipt)<=256
        elif type(receipt) is dict:
            # Exact durable gate response; do not persist arbitrary sensitive
            # metadata supplied by a callback.
            if result["outcome"]=="confirmed" and action["verb"] in ("deny","activate","stop"):
                required={"replica","identity_sha256","controller_id","state","revision","fence","updated","inflight","uncertain"}
                expected_states={"deny":{"draining","inactive"},"activate":{"active"},"stop":{"inactive"}}
                valid=(set(receipt)==required and receipt["replica"]==action["replica"]
                       and receipt["identity_sha256"]==action["identity_sha256"] and receipt["controller_id"]==action["controller_id"]
                       and receipt["fence"]==action["fence"] and receipt["revision"]==action["expected_revision"]+1
                       and receipt["state"] in expected_states[action["verb"]] and num(receipt["updated"])
                       and uint(receipt["inflight"]) and uint(receipt["uncertain"]))
            else:valid=set(receipt)=={"code"} and isinstance(receipt["code"],str) and len(receipt["code"])<=128
        else:valid=False
        if action["source"]=="operator_actual" and action["verb"] in ("deny","activate","stop") and result["outcome"]=="confirmed":
            valid=valid and type(receipt) is dict
    if not valid or result["outcome"]!="confirmed":
        hold(s,now,"action_rejected" if valid and result["outcome"]=="rejected" else "action_outcome_uncertain")
        return "manual_hold"
    phase=action["phase"]
    if action["verb"] in ("deny","activate","stop"):w["gate_fence"]=action["fence"]
    # Acknowledgement is not observed completion; next independent fresh
    # observation must establish the exact required durable condition.
    w["receipt"]=result["receipt"];w["issued"]=None
    w["phase"]={"apply_start":"wait_ready","deny":"wait_drain","activate":"wait_active","apply_stop":"wait_stopped","stop_gate":"wait_inactive"}[phase]
    event(s,now,"acknowledged",phase);return w["phase"]


class StateStore:
    """Private local single-controller POSIX JSON store; not distributed HA."""

    def __init__(self,path):
        self.path=Path(path)
        self.lock_path=self.path.with_name(self.path.name+".lock")

    def _lock(self):
        fd=os.open(self.lock_path,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        try:
            st=os.fstat(fd);need(stat.S_ISREG(st.st_mode) and st.st_uid==os.getuid() and not st.st_mode&0o077,"unsafe state lock")
            fcntl.flock(fd,fcntl.LOCK_EX)
            return fd
        except BaseException:os.close(fd);raise

    def _read(self):
        fd=os.open(self.path,os.O_RDONLY|os.O_NOFOLLOW)
        with os.fdopen(fd,"rb") as f:
            st=os.fstat(f.fileno());need(stat.S_ISREG(st.st_mode) and st.st_uid==os.getuid() and not st.st_mode&0o077,"unsafe controller state")
            raw=f.read(MAX_BYTES+1)
        need(len(raw)<=MAX_BYTES,"controller state exceeds bounded size")
        return validate_controller(json.loads(raw))

    def _write(self,s):
        s=validate_controller(s);raw=json.dumps(s,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
        need(len(raw)<=MAX_BYTES,"controller state exceeds bounded size")
        fd,name=tempfile.mkstemp(prefix=".gf-controller-",dir=self.path.parent)
        try:
            with os.fdopen(fd,"wb") as f:f.write(raw);f.flush();os.fsync(f.fileno())
            os.replace(name,self.path)
            d=os.open(self.path.parent,os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(d)
            finally:os.close(d)
        finally:
            if os.path.exists(name):os.unlink(name)

    def initialize(self,state):
        fd=self._lock()
        try:
            need(not self.path.exists() and not self.path.is_symlink(),"controller already initialized")
            self._write(validate_controller(state))
            return state
        finally:os.close(fd)

    def read(self):
        fd=self._lock()
        try:return self._read()
        finally:os.close(fd)

    def tick(self,obs,adapter,*,now=None,expected_revision=None):
        now=time.time() if now is None else now;need(num(now),"invalid controller time")
        fd=self._lock()
        try:
            s=self._read()
            need(expected_revision is None or s["revision"]==expected_revision,"controller revision conflict")
            need(now>=s["last_scale_at"],"controller clock moved before cooldown")
            action,reason=next_step(s,obs,now)
            s["revision"]+=1;self._write(s)
            if action is None:return {"reason":reason,"state":s,"action":None}
            # Write-ahead intent is durable before adapter I/O. Do not catch
            # BaseException: hard crash leaves issued marker for safe hold.
            try:result=adapter(action)
            except Exception:result=None
            reason=acknowledge(s,action,result,now)
            s["revision"]+=1;self._write(s)
            return {"reason":reason,"state":s,"action":{k:v for k,v in action.items() if k!="plan"}}
        finally:os.close(fd)

    def reconcile(self,obs,*,choice,expected_revision,now=None,confirmed=False):
        """Explicitly acknowledge a hold only after independently observed stable
        old or desired state. Never performs rollback mutations automatically."""
        now=time.time() if now is None else now;need(confirmed is True,"explicit manual reconciliation required")
        fd=self._lock()
        try:
            s=self._read();need(s["revision"]==expected_revision and s["hold"] is not None,"no matching held revision")
            need(choice in ("previous","desired"),"invalid resolution")
            w=s["wave"];need(choice=="previous" or w is not None,"no desired wave")
            o=observation(s,obs,now)
            need(s["last_observed_at"] is None or o["observed_at"]>s["last_observed_at"],"fresh reconciliation observation required")
            target=s["lifecycle"] if choice=="previous" else w["target_state"]
            need(stable(target["history"][-1]["spec"],o),"observed deployment/router state does not match selected resolution; manual rollback required")
            s["lifecycle"]=target;s["wave"]=None;s["hold"]=None;s["samples"]=[];s["last_observed_at"]=o["observed_at"]
            s["last_scale_at"]=now;s["fence"]=max(s["fence"],max(r["gate_fence"] for r in o["replicas"].values()))
            event(s,now,"manual_reconcile",choice);s["revision"]+=1;self._write(s);return s
        finally:os.close(fd)


class LifecycleApplyAdapter:
    """Opt-in operator adapter. Router callback must use durable, fenced ledger."""
    def __init__(self,gate_adapter,*,context,namespace,execute=False,runner=None,begin_apply=None,finish_apply=None):
        self.gate=gate_adapter;self.context=context;self.namespace=namespace;self.execute=execute;self.runner=runner
        self.begin_apply=begin_apply;self.finish_apply=finish_apply
    def __call__(self,action):
        if action["source"]!="operator_actual" or self.execute is not True:
            # Never report dry-run/no mutation as a successful live control action.
            return {"action_id":action["action_id"],"fence":action["fence"],"outcome":"rejected","receipt":"live_adapter_not_enabled"}
        if action["verb"] in ("deny","activate","stop"):
            fields=("action_id","fence","verb","replica","identity_sha256","plan_sha256","expected_revision","controller_id","evidence")
            return self.gate({k:action[k] for k in fields})
        plan=action["plan"]
        need(action["plan_sha256"]==plan["plan_sha256"],"action plan mismatch")
        # No external apply without transactionally closing durable admission
        # and fencing competing controllers. On error leave the intent held.
        need(callable(self.begin_apply) and callable(self.finish_apply),"durable external apply intent adapter required")
        intent=self.begin_apply(action)
        need(intent.get("state")=="applying" and intent.get("fence")==action["fence"],"durable apply intent not established")
        output=apply_service(plan,context=self.context,namespace=self.namespace,
            confirm_plan_sha256=action["plan_sha256"],confirm_pool_review_sha256=plan["spec"]["pool"]["review_sha256"],
            execute=True,wave_replica=action["replica"],
            confirm_router_drained_plan_sha256=action["plan_sha256"] if action["phase"]=="apply_stop" and action["drain_receipt"] else None,
            runner=self.runner)
        need(output["cluster_changed"] is True,"apply not confirmed")
        done=self.finish_apply(action,confirmed=True)
        need(done.get("state") in ("inactive","draining") and done.get("fence")==action["fence"] and not done.get("apply_intent"),"durable apply completion not confirmed")
        return {"action_id":action["action_id"],"fence":action["fence"],"outcome":"confirmed","receipt":"kubernetes_apply_accepted"}


class FixtureAdapter:
    """Explicit local protocol fixture; never calls Kubernetes or a router."""
    def __call__(self,action):
        need(action["source"]=="fixture","fixture adapter refuses operator observation")
        return {"action_id":action["action_id"],"fence":action["fence"],"outcome":"confirmed","receipt":"synthetic_fixture_ack"}


def read(path):
    with open(path,"rb") as f:raw=f.read(MAX_BYTES+1)
    need(len(raw)<=MAX_BYTES,"input too large")
    return json.loads(raw)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest="cmd",required=True)
    a=sub.add_parser("init");a.add_argument("store");a.add_argument("lifecycle");a.add_argument("policy");a.add_argument("--fixture",action="store_true");a.add_argument("--controller-id")
    a=sub.add_parser("status");a.add_argument("store")
    a=sub.add_parser("fixture-tick");a.add_argument("store");a.add_argument("observation");a.add_argument("--now",type=float)
    a=sub.add_parser("reconcile");a.add_argument("store");a.add_argument("observation");a.add_argument("choice",choices=("previous","desired"));a.add_argument("--expected-revision",type=int,required=True);a.add_argument("--confirm",action="store_true")
    v=p.parse_args(argv);store=StateStore(v.store)
    try:
        if v.cmd=="init":r=store.initialize(new_controller(read(v.lifecycle),read(v.policy),mode="fixture" if v.fixture else "operator",controller_id=v.controller_id))
        elif v.cmd=="status":r=store.read()
        elif v.cmd=="fixture-tick":
            need(store.read()["mode"]=="fixture","fixture CLI requires explicit fixture controller")
            r=store.tick(read(v.observation),FixtureAdapter(),now=v.now)
        else:r=store.reconcile(read(v.observation),choice=v.choice,expected_revision=v.expected_revision,confirmed=v.confirm)
        print(json.dumps(r,indent=2));return 0
    except (ValueError,TypeError,KeyError,AttributeError,OSError):p.error("invalid controller state, observation or operator prerequisite")


if __name__=="__main__":raise SystemExit(main())

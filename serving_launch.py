"""Operator-authorized, one-replica initial model launch with durable checkpoints.

A launch is not a GPU benchmark. This module accepts reviewed local ModelStore
artifacts, exact dedicated NVIDIA lifecycle templates and static private router
origins. It never downloads a model or accepts tenant-selected endpoints.
"""
import argparse
import contextlib
import copy
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import time
import uuid

import serving_lifecycle as lc
from model_distribution import ArtifactRepository, transfer
from model_install import directory, regular, read_json, fsync_dir
from serving_engines import parse_replica, response, read_bounded, decode

PLAN="gf-serving-launch-plan-v1"
STATE="gf-serving-launch-journal-v1"
MAX_JOURNAL=4*1024*1024
STATES={"prepared","artifact_ready","deny_intent","denied","apply_intent","applied",
        "verified","activate_intent","active","rollback_deny_intent","rollback_denied",
        "rollback_apply_intent","rollback_applied","stop_intent","rolled_back",
        "failed","uncertain"}
DISABLED={"inactive","disabled","draining","stopped"}
TERMINAL={"active","rolled_back","failed","uncertain"}

def need(v,msg):
    if not v:raise ValueError(msg)

def _digest(v):return lc.sha(v)

def _identity(spec,replica):
    from serving_controller import replica_identity
    return replica_identity(spec,replica)

def _check_artifact(record,spec,*,require_verified=True):
    a=spec["artifact"];contract=record.get("slice_contract",{})
    need(not require_verified or record.get("verified") is True,"verified reviewed model artifact required")
    need((record["artifact_id"],record["manifest_sha256"],record["review_sha256"],record["profile"])==
         (a["id"],a["manifest_sha256"],a["review_sha256"],spec["profile"]),"artifact identity or profile does not match approved template")
    need(all(contract.get(k)==a[k] for k in ("tokenizer_subpath","kv_bytes_per_token","max_context")),"artifact runtime contract mismatch")

def _endpoint_check(endpoint,spec,replica,origin):
    # No live endpoint may be supplied to a launch request. Caller selects a
    # pre-reviewed static replica config; pin its entire digest to the plan.
    need(type(endpoint) is dict and endpoint.get("endpoint","").rstrip("/")==origin
         and endpoint.get("engine")==spec["engine"] and spec["engine"] in ("vllm","sglang") and endpoint.get("model")==spec["profile"]
         and endpoint.get("upstream_model")==spec["profile"]
         and endpoint.get("max_context")==spec["artifact"]["max_context"],"static replica config differs from lifecycle identity")
    from serving_engines import private_ip
    ip=private_ip(endpoint.get("connect_ip"))
    slot=next(x for x in spec["slots"] if x["replica"]==replica)
    need(not ip.is_loopback and slot.get("cluster_ip")==endpoint.get("connect_ip"),
         "reviewed static ClusterIP must exactly match private router pin")
    need(isinstance(endpoint.get("token_env"),str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}",endpoint["token_env"])
         and isinstance(endpoint.get("ca_file"),str) and os.path.isabs(endpoint["ca_file"]),"reviewed TLS CA and engine credential reference required")
    need(endpoint.get("health_path","/health")=="/health","reviewed dedicated health route required")

def make_launch_plan(record,template,endpoint,controller_id,*,allow_rollback=False,_require_verified=True):
    spec=lc.validate_spec(template)
    need(spec["replicas"]==1 and spec["min_available"] in (0,1),"initial launch starts exactly one dedicated replica")
    need(type(allow_rollback) is bool,"rollback authorization flag required")
    need(isinstance(controller_id,str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}",controller_id),"approved controller ID required")
    _check_artifact(record,spec,require_verified=_require_verified)
    service_plan=lc.plan_service(spec)
    replica,=lc.active_slots(spec)
    action=next(a for a in service_plan["actions"] if a["replica"]==replica)
    _endpoint_check(endpoint,spec,replica,action["candidate_private_origin"])
    stop=copy.deepcopy(spec);stop["replicas"]=stop["min_available"]=0
    rollback=lc.plan_service(stop,spec)
    result={"schema":PLAN,"launch_id":spec["name"],"replica":replica,
            "identity_sha256":_identity(spec,replica),"controller_id":controller_id,
            "endpoint_sha256":_digest(endpoint),"candidate_private_origin":action["candidate_private_origin"],
            "artifact_id":record["artifact_id"],"manifest_sha256":record["manifest_sha256"],
            "review_sha256":record["review_sha256"],"allow_rollback":allow_rollback,
            "lifecycle_plan":service_plan,"rollback_plan":rollback}
    result["launch_sha256"]=_digest(result)
    return result

def validate_plan(plan,endpoint,record,template,controller_id):
    need(plan.get("schema")==PLAN,"invalid launch schema")
    expected=make_launch_plan(record,template,endpoint,controller_id,allow_rollback=plan["allow_rollback"],_require_verified=False)
    need(plan==expected,"launch plan differs from approved template, artifact or endpoint")
    return expected

class LaunchJournal:
    """One coordinator, operator-owned private POSIX root, CAS checkpoints."""
    def __init__(self,root):
        self.root=Path(root)
        with directory(self.root) as fd:
            st=os.fstat(fd)
            need(st.st_uid==os.geteuid() and not st.st_mode&0o077,"launch journal root must be private operator-owned directory")
    @contextlib.contextmanager
    def lock(self):
        with directory(self.root) as fd:
            l=os.open(".launch.lock",os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW|os.O_NONBLOCK,0o600,dir_fd=fd)
            try:
                st=os.fstat(l);need(stat.S_ISREG(st.st_mode) and st.st_nlink==1 and st.st_uid==os.geteuid() and not st.st_mode&0o077,"invalid journal lock")
                try:fcntl.flock(l,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:raise ValueError("another launch coordinator is running; inspect later") from None
                yield
            finally:os.close(l)
    def path(self,launch_id):
        lc.valid(launch_id,lc.DNS,"invalid launch ID")
        return self.root/(launch_id+".json")
    def read(self,launch_id):
        path=self.path(launch_id)
        with directory(self.root) as fd:
            try:
                with regular(fd,path.name) as (_,st):
                    need(st.st_uid==os.geteuid() and not st.st_mode&0o077,"journal is not private")
                state=read_json(fd,path.name,MAX_JOURNAL)
            except FileNotFoundError:return None
        need(type(state) is dict and set(state)=={"schema","plan","revision","phase","details","updated_at"}
             and state["schema"]==STATE and state["plan"]["launch_id"]==launch_id
             and state["phase"] in STATES and lc.integer(state["revision"],1,1000000,"invalid journal revision")
             and type(state["details"]) is dict,"invalid launch journal state")
        plan=state["plan"];need(plan["launch_sha256"]==_digest({k:v for k,v in plan.items() if k!="launch_sha256"}),"journal plan digest mismatch")
        return state
    def write(self,plan,expected,phase,details):
        need(phase in STATES,"invalid launch phase")
        path=self.path(plan["launch_id"]);old=self.read(plan["launch_id"])
        need((old["revision"] if old else 0)==expected,"launch state changed; reload")
        need(not old or old["plan"]==plan,"different reviewed launch already exists")
        state={"schema":STATE,"plan":plan,"phase":phase,"revision":expected+1,"details":details,"updated_at":time.time()}
        raw=json.dumps(state,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()
        need(len(raw)<=MAX_JOURNAL,"launch journal exceeds bound")
        with directory(self.root) as fd:
            temp=".launch-"+uuid.uuid4().hex
            out=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=fd)
            try:
                with os.fdopen(out,"wb") as f:f.write(raw);f.flush();os.fsync(f.fileno())
                os.replace(temp,path.name,src_dir_fd=fd,dst_dir_fd=fd);os.fsync(fd)
            finally:
                try:os.unlink(temp,dir_fd=fd)
                except FileNotFoundError:pass
        return state

def _uids(obs):
    dep=obs.get("deployment_uid");svc=obs.get("service_uid")
    valid=lambda x:isinstance(x,str) and bool(re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}",x))
    if not(valid(dep) and valid(svc)):return None
    return {"deployment_uid":dep,"service_uid":svc}

def _trusted_observation(obs,plan,*,stopping=False):
    expected=plan["rollback_plan"] if stopping else plan["lifecycle_plan"]
    need(type(obs) is dict and obs.get("replica")==plan["replica"]
         and obs.get("identity_sha256")==plan["identity_sha256"]
         and obs.get("plan_sha256")==expected["plan_sha256"]
         and obs.get("state") in ("absent","starting","ready","failed","stopped","conflict","unknown")
         and type(obs.get("observed_at")) in (int,float)
         and 0<=time.time()-obs["observed_at"]<=10,"stale or unrelated Kubernetes observation")
    if obs["state"]=="ready":
        need(_uids(obs) and obs.get("kubernetes_ready") is True and obs.get("private_service") is True and obs.get("model_identity_verified") is True,"ready witness incomplete")
    if obs["state"]=="stopped":
        need(_uids(obs) and obs.get("observed_stopped") is True,"stopped witness incomplete")
    return obs

class KubernetesLaunchAdapter:
    """Fixed kubectl commands and pinned HTTPS probes; no remote shell."""
    def __init__(self,endpoint,runtime,runner=None,probe=None):
        self.endpoint=copy.deepcopy(endpoint);self.runtime=runtime;self.runner=runner;self.probe=probe
    def _get(self,s,*args):
        cmd=["kubectl","--context",s["context"],"--namespace",s["namespace"],"--request-timeout=10s","get",*args,"-o","json"]
        if self.runner:return self.runner(cmd,None)
        r=subprocess.run(cmd,capture_output=True,timeout=15,check=True)
        need(len(r.stdout)<=16*1024*1024,"Kubernetes response too large")
        return decode(r.stdout) if r.stdout.strip() else {}
    def apply(self,plan,action,stopping=False):
        # ONLY the durable runtime adapter may perform the Kubernetes write.
        # Its transaction intent fences all other controllers while external
        # mutation is in flight or its acceptance remains uncertain.
        try:
            receipt=self.runtime(action)
            confirmed=bool(type(receipt) is dict and receipt.get("action_id")==action["action_id"]
                 and receipt.get("fence")==action["fence"] and receipt.get("outcome")=="confirmed")
            owner=_uids(self.observe(plan,stopping=stopping)) if confirmed else None
            return {"confirmed":confirmed,"owner":owner}
        except Exception:
            return {"confirmed":False,"owner":None}
    def _probe_model(self,plan):
        if self.probe:return self.probe(plan)
        r=parse_replica(plan["replica"],self.endpoint,os.environ)
        end=time.monotonic()+5
        try:
            with response(r,"GET","/health",end) as (res,sock):read_bounded(res,sock,end,64*1024)
            with response(r,"GET","/v1/models",end) as (res,sock):v=decode(read_bounded(res,sock,end,256*1024))
            models=v.get("data")
            # Dedicated instance must expose only the explicitly reviewed model.
            return type(models) is list and len(models)==1 and type(models[0]) is dict and models[0].get("id")==r.upstream_model
        except Exception:
            return None
    def observe(self,plan,*,stopping=False):
        p=plan["rollback_plan"] if stopping else plan["lifecycle_plan"];s=p["spec"];rid=plan["replica"]
        name=next(a["deployment"] for a in p["actions"] if a["replica"]==rid)
        wanted={x["kind"]:x for x in p["manifest"]["items"] if x["kind"]=="NetworkPolicy" or x["metadata"]["name"]==name}
        def result(state,**kw):return {"replica":rid,"identity_sha256":plan["identity_sha256"],"plan_sha256":p["plan_sha256"],"observed_at":time.time(),"state":state,**kw}
        try:
            d=self._get(s,"deployment",name,"--ignore-not-found");sv=self._get(s,"service",name,"--ignore-not-found")
            net=self._get(s,"networkpolicy",wanted["NetworkPolicy"]["metadata"]["name"],"--ignore-not-found")
            if not any((d,sv,net)):return result("absent")
            if not d or not sv or not net:return result("starting")
            meta=d.get("metadata",{});smeta=sv.get("metadata",{});nm=net.get("metadata",{})
            uids={"deployment_uid":meta.get("uid"),"service_uid":smeta.get("uid")}
            if not _uids(uids):return result("conflict")
            reviewed=wanted["Deployment"]["spec"]
            if (meta.get("namespace")!=s["namespace"] or meta.get("labels")!=wanted["Deployment"]["metadata"]["labels"]
               or d.get("spec",{}).get("selector")!=reviewed["selector"]
               or d.get("spec",{}).get("replicas")!=reviewed["replicas"]
               or d.get("spec",{}).get("strategy",{}).get("type")!="Recreate"
               or not lc._safe_template(d.get("spec",{}).get("template",{}))
               or not lc._contains(d.get("spec",{}).get("template",{}),reviewed["template"])
               or smeta.get("namespace")!=s["namespace"] or smeta.get("labels")!=wanted["Service"]["metadata"]["labels"]
               or sv.get("spec",{}).get("type")!="ClusterIP" or sv["spec"].get("externalIPs")
               or not lc._contains(sv["spec"],wanted["Service"]["spec"])
               or sv["spec"].get("clusterIP")!=self.endpoint["connect_ip"]
               or nm.get("namespace")!=s["namespace"] or nm.get("labels",{}).get(lc.LABEL)!=s["name"]
               or not lc._contains(net.get("spec",{}),wanted["NetworkPolicy"]["spec"])):
                return result("conflict")
            generation=meta.get("generation");ds=d.get("status",{})
            if type(generation) is not int or ds.get("observedGeneration",0)<generation:return result("starting",**uids)
            labels=lc.LABEL+"="+s["name"]+","+lc.WORKER+"="+rid
            rs=self._get(s,"replicasets","-l",labels).get("items",[])
            pods=self._get(s,"pods","-l",labels).get("items",[])
            slices=self._get(s,"endpointslices","-l","kubernetes.io/service-name="+name).get("items",[])
            def owned(obj,kind,uid):
                return any(x.get("kind")==kind and x.get("uid")==uid and x.get("controller") is True for x in obj.get("metadata",{}).get("ownerReferences",[]))
            rs_ids={x.get("metadata",{}).get("uid") for x in rs if owned(x,"Deployment",uids["deployment_uid"])}
            if any(not any(owned(x,"ReplicaSet",uid) for uid in rs_ids if uid) for x in pods):return result("conflict")
            live=[x for x in pods if x.get("status",{}).get("phase") not in ("Succeeded","Failed")]
            endpoints=[(entry,ep) for entry in slices for ep in entry.get("endpoints",[]) if ep.get("conditions",{}).get("ready") is True]
            if stopping:
                if ds.get("replicas",0)==ds.get("readyReplicas",0)==ds.get("availableReplicas",0)==0 and not live and not endpoints:
                    return result("stopped",observed_stopped=True,**uids)
                return result("starting",**uids)
            failure=any((c.get("type")=="Progressing" and c.get("status")=="False" and c.get("reason")=="ProgressDeadlineExceeded") or
                        (c.get("type")=="ReplicaFailure" and c.get("status")=="True") for c in ds.get("conditions",[]))
            if failure:return result("failed",**uids)
            if not(ds.get("replicas",0)==ds.get("readyReplicas",0)==ds.get("availableReplicas",0)==1 and len(live)==len(endpoints)==1):
                return result("starting",**uids)
            pod=live[0];pm=pod.get("metadata",{});ps=pod.get("status",{});ep_slice,ep=endpoints[0];ref=ep.get("targetRef",{})
            if (pm.get("namespace")!=s["namespace"] or not pm.get("uid") or pm.get("deletionTimestamp") or ps.get("phase")!="Running" or
                not any(c.get("type")=="Ready" and c.get("status")=="True" for c in ps.get("conditions",[])) or
                not lc._contains(pod.get("spec",{}).get("containers",[]),reviewed["template"]["spec"]["containers"]) or
                ref.get("kind")!="Pod" or ref.get("uid")!=pm["uid"] or ref.get("namespace")!=s["namespace"] or ep.get("conditions",{}).get("terminating") or
                not ps.get("podIP") or ep.get("addresses")!=[ps["podIP"]] or
                not any(x.get("name")=="https" and x.get("port")==8443 for x in ep_slice.get("ports",[]))):
                return result("conflict")
            statuses=ps.get("containerStatuses",[]);approved=s["image"].rsplit("@",1)[1]
            if len(statuses)!=1 or not (statuses[0].get("imageID","").endswith("@"+approved) or statuses[0].get("imageID","")==approved):
                return result("conflict")
            probe=self._probe_model(plan)
            if probe is False:return result("failed",**uids)
            if probe is not True:return result("starting",**uids)
            return result("ready",kubernetes_ready=True,private_service=True,model_identity_verified=True,**uids)
        except Exception:
            return result("unknown")

class LaunchWorkflow:
    def __init__(self,journal,source_root,repository_root,adapter,gate,gate_status,*,max_bytes=None):
        self.journal=journal;self.source_root=source_root;self.repository_root=repository_root
        self.adapter=adapter;self.gate=gate;self.gate_status=gate_status;self.max_bytes=max_bytes
    def _status(self,plan):
        g=self.gate_status(plan["replica"])
        need(type(g) is dict and g.get("identity_sha256")==plan["identity_sha256"]
             and g.get("controller_id")==plan["controller_id"]
             and type(g.get("revision")) is int and g["revision"]>=0
             and type(g.get("fence")) is int and g["fence"]>=0
             and type(g.get("inflight")) is int and type(g.get("uncertain")) is int
             and g["inflight"]>=0 and g["uncertain"]>=0,"durable gate identity/status unavailable")
        return g
    @staticmethod
    def _quiet(g):return g.get("state") in DISABLED and g.get("inflight")==g.get("uncertain")==0
    def advance(self,plan,*,confirm_launch_sha256,endpoint,template,controller_id):
        """Resume one state step; caller must explicitly authorize exact plan.
        Intent phases are durable BEFORE external mutations. No intent reissue.
        """
        need(confirm_launch_sha256==plan.get("launch_sha256"),"exact reviewed launch digest required")
        with self.journal.lock():
            current=self.journal.read(plan["launch_id"])
            repo=ArtifactRepository(self.source_root)
            # Full hashing is done before the initial plan and again just
            # before deployment; routine wait/resume only checks identity,
            # immutable metadata and path inventory, not hundreds of GB.
            record=repo.verify(plan["artifact_id"]) if current is None else repo.manifest(plan["artifact_id"])[0]
            validate_plan(plan,endpoint,record,template,controller_id)
            if current is None:return self.journal.write(plan,0,"prepared",{})
            need(current["plan"]==plan,"journal already contains a different launch")
            phase=current["phase"];details=current["details"].copy()
            if phase in TERMINAL:return current
            def setphase(nextphase,**more):return self.journal.write(plan,current["revision"],nextphase,{**details,**more})
            def observe(stopping=False):
                return _trusted_observation(self.adapter.observe(plan,stopping=stopping),plan,stopping=stopping)
            def same_owner(obs):return details.get("owner") is not None and _uids(obs)==details["owner"]
            def gate_action(verb,g,obs=None):
                lp=plan["rollback_plan"] if verb=="stop" else plan["lifecycle_plan"]
                action={"action_id":uuid.uuid4().hex,"fence":g["fence"]+1,"verb":verb,"replica":plan["replica"],"identity_sha256":plan["identity_sha256"],
                        "controller_id":plan["controller_id"],"expected_revision":g["revision"],"plan_sha256":lp["plan_sha256"]}
                action.update(plan=lp,source="operator_actual",phase=verb,observed_at=time.time())
                if obs is not None:
                    action["evidence"]={k:obs[k] for k in ("observed_at","identity_sha256","plan_sha256","kubernetes_ready","private_service","observed_stopped") if k in obs}
                return action
            def mutate_gate(intent,verb,g,obs=None):
                action=gate_action(verb,g,obs)
                # Journal intent and exact fence before calling the external
                # durable ledger, even if it throws or the process crashes.
                saved=setphase(intent,gate_action=action,gate_confirmed=False)
                try:
                    receipt=self.gate(action)
                    if type(receipt) is dict and receipt.get("action_id")==action["action_id"] and receipt.get("fence")==action["fence"] and receipt.get("outcome")=="confirmed":
                        return self.journal.write(plan,saved["revision"],intent,{**saved["details"],"gate_confirmed":True})
                except Exception:pass
                return saved
            if phase=="prepared":
                dest=self.repository_root or self.source_root
                if self.repository_root and Path(dest)!=Path(self.source_root):
                    kw={} if self.max_bytes is None else {"max_bytes":self.max_bytes}
                    r=transfer(self.source_root,dest,plan["artifact_id"],**kw)
                    need(r["complete"],"artifact distribution incomplete")
                r=ArtifactRepository(dest).verify(plan["artifact_id"]);_check_artifact(r,template)
                return setphase("artifact_ready",artifact_verified=True)
            if phase=="artifact_ready":
                obs=observe();g=self._status(plan)
                if obs["state"]!="absent" or not self._quiet(g):return setphase("failed",reason="initial_ownership_or_gate_not_clean")
                return mutate_gate("deny_intent","deny",g)
            if phase in ("deny_intent","rollback_deny_intent","activate_intent","stop_intent"):
                action=details["gate_action"];g=self._status(plan)
                # Never resend an uncertain external mutation. Only exact
                # fence progression + expected state reconciles it.
                if (g["fence"]!=action["fence"] or g["revision"]<=action["expected_revision"]
                    or g.get("last_action_id")!=action["action_id"] or g.get("plan_sha256")!=action["plan_sha256"]):
                    return setphase("uncertain",reason="gate_outcome_not_confirmed")
                if phase=="activate_intent":
                    if g["state"]!="active":return setphase("uncertain",reason="activation_not_confirmed")
                    return setphase("active",gate_revision=g["revision"],gate_fence=g["fence"])
                if phase=="stop_intent":
                    if g["state"] not in ("inactive","disabled","stopped") or not self._quiet(g):return setphase("uncertain",reason="stop_gate_not_confirmed")
                    return setphase("rolled_back",gate_revision=g["revision"],gate_fence=g["fence"])
                if not self._quiet(g):return setphase("uncertain",reason="deny_or_drain_not_confirmed")
                return setphase("denied" if phase=="deny_intent" else "rollback_denied",gate_revision=g["revision"],gate_fence=g["fence"])
            if phase in ("denied","rollback_denied"):
                stopping=phase=="rollback_denied";g=self._status(plan);obs=observe()
                if not(self._quiet(g) and g["revision"]==details["gate_revision"] and g["fence"]==details["gate_fence"]):
                    return setphase("uncertain",reason="gate_changed_before_apply")
                if (not stopping and obs["state"]!="absent") or (stopping and (not same_owner(obs) or obs["state"]!="failed")):
                    return setphase("uncertain",reason="ownership_changed_before_apply")
                if not stopping:
                    # Verify exact bytes still exist in the reviewed shared PVC
                    # backing root immediately before applying.
                    r=ArtifactRepository(self.repository_root or self.source_root).verify(plan["artifact_id"])
                    _check_artifact(r,template)
                lp=plan["rollback_plan"] if stopping else plan["lifecycle_plan"]
                action=gate_action("apply",g)
                action.update(plan_sha256=lp["plan_sha256"],plan=lp,source="operator_actual",
                              phase="apply_stop" if stopping else "apply_start",drain_receipt=details.get("gate_action") if stopping else None)
                saved=setphase("rollback_apply_intent" if stopping else "apply_intent",apply_action=action,apply_confirmed=False)
                try:receipt=self.adapter.apply(plan,action,stopping=stopping)
                except Exception:receipt={"confirmed":False}
                if receipt.get("confirmed") is True:
                    g=self._status(plan)
                    if self._quiet(g) and g["fence"]==action["fence"] and g["revision"]>action["expected_revision"] and not g.get("apply_intent") and g.get("last_action_id")==action["action_id"] and g.get("plan_sha256")==action["plan_sha256"]:
                        owner=receipt.get("owner")
                        if stopping:
                            if owner is not None and owner!=details.get("owner"):
                                return self.journal.write(plan,saved["revision"],"uncertain",{**saved["details"],"reason":"rollback_apply_ownership_changed"})
                            owner=details.get("owner")
                        return self.journal.write(plan,saved["revision"],"rollback_applied" if stopping else "applied",
                            {**saved["details"],"owner":owner,"apply_owner_confirmed":owner is not None,"apply_confirmed":True,
                             "gate_revision":g["revision"],"gate_fence":g["fence"]})
                return saved
            if phase in ("apply_intent","applied","rollback_apply_intent","rollback_applied"):
                stopping=phase.startswith("rollback");obs=observe(stopping)
                if phase in ("apply_intent","rollback_apply_intent"):
                    action=details["apply_action"];g=self._status(plan)
                    # The runtime's durable applying hold must be resolved
                    # by its explicit reconciliation procedure, never this
                    # launch orchestration observing something plausible.
                    if g.get("apply_intent") or g.get("state")=="applying":
                        return current
                    if not(self._quiet(g) and g["fence"]==action["fence"] and g["revision"]>action["expected_revision"] and g.get("last_action_id")==action["action_id"] and g.get("plan_sha256")==action["plan_sha256"]):
                        return setphase("uncertain",reason="apply_gate_outcome_unconfirmed")
                    if obs["state"]!=("stopped" if stopping else "ready"):return current
                    if stopping and not same_owner(obs):return setphase("uncertain",reason="stop_ownership_not_confirmed")
                    return setphase("rollback_applied" if stopping else "applied",owner=_uids(obs),
                                    apply_reconciled=True,gate_revision=g["revision"],gate_fence=g["fence"])
                if obs["state"] in ("conflict","absent"):return setphase("uncertain",reason="apply_identity_or_presence_uncertain")
                if obs["state"]=="unknown":return current
                owner=_uids(obs)
                if details.get("owner") is not None and owner is not None and not same_owner(obs):
                    return setphase("uncertain",reason="deployment_or_service_uid_changed")
                if stopping:
                    if obs["state"]!="stopped":return current
                    if not same_owner(obs):return setphase("uncertain",reason="stop_ownership_not_confirmed")
                    g=self._status(plan)
                    if not(self._quiet(g) and g["revision"]==details["gate_revision"] and g["fence"]==details["gate_fence"]):
                        return setphase("uncertain",reason="gate_changed_during_rollback")
                    return mutate_gate("stop_intent","stop",g,obs)
                if obs["state"]=="starting":
                    if owner and not details.get("owner"):return setphase("applied",owner=owner)
                    return current
                if obs["state"]=="failed":
                    if not(plan["allow_rollback"] and owner and details.get("apply_confirmed") is True and details.get("apply_owner_confirmed") is True and same_owner(obs)):
                        return setphase("failed",reason="startup_failed_rollback_not_authorized")
                    g=self._status(plan)
                    if not(self._quiet(g) and g["revision"]==details["gate_revision"] and g["fence"]==details["gate_fence"]):
                        return setphase("uncertain",reason="unsafe_to_rollback_active_or_ambiguous_work")
                    # Persist observed ownership before any rollback gate.
                    return setphase("applied",owner=owner,startup_failed=True) if not details.get("startup_failed") else mutate_gate("rollback_deny_intent","deny",g)
                if obs["state"]=="ready":
                    return setphase("verified",owner=owner,apply_reconciled=details.get("apply_reconciled",False))
                return current
            if phase=="verified":
                obs=observe();g=self._status(plan)
                if obs["state"]!="ready" or not same_owner(obs) or not(self._quiet(g) and g["revision"]==details["gate_revision"] and g["fence"]==details["gate_fence"]):
                    return setphase("uncertain",reason="activation_witness_or_gate_changed")
                return mutate_gate("activate_intent","activate",g,obs)
            raise ValueError("unknown launch phase")

    def run(self,plan,*,wait_seconds=60,**approval):
        need(type(wait_seconds) is int and 0<=wait_seconds<=600,"invalid launch wait bound")
        due=time.monotonic()+wait_seconds
        while True:
            previous=self.journal.read(plan["launch_id"])
            result=self.advance(plan,**approval)
            if result["phase"] in TERMINAL:return result
            if previous and previous["revision"]==result["revision"]:
                if time.monotonic()>=due:return result
                time.sleep(min(1,max(0,due-time.monotonic())))
            elif time.monotonic()>=due and wait_seconds:return result
            # wait=0 is a single actual phase step (use advance() directly).
            if wait_seconds==0:return result

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config",required=True,help="trusted operator-owned launch configuration JSON")
    q=p.add_subparsers(dest="command",required=True)
    q.add_parser("plan")
    a=q.add_parser("run");a.add_argument("plan");a.add_argument("--confirm-launch-sha256",required=True);a.add_argument("--execute",action="store_true");a.add_argument("--wait-seconds",type=int,default=60)
    q.add_parser("status")
    a=p.parse_args(argv);plane=None
    try:
        cfg=lc.read_json(a.config)
        need(type(cfg) is dict and set(cfg)=={"schema","journal_root","artifact_source_root","repository_root","template","serving_plane","tenant_ids","pg_dsn_env","allow_rollback"} and cfg["schema"]=="gf-serving-launch-config-v1","invalid trusted launch configuration")
        template=lc.validate_spec(cfg["template"]);rid,=lc.active_slots(template)
        endpoints=cfg["serving_plane"]["router"]["replicas"];endpoint=endpoints[rid]
        managed=cfg["serving_plane"]["managed_replicas"][rid];controller=managed["controller_id"]
        record=ArtifactRepository(cfg["artifact_source_root"]).verify(template["artifact"]["id"])
        plan=make_launch_plan(record,template,endpoint,controller,allow_rollback=cfg["allow_rollback"])
        need(managed["identity_sha256"]==plan["identity_sha256"],"static admission identity differs from plan")
        journal=LaunchJournal(cfg["journal_root"])
        if a.command=="plan":out=plan
        elif a.command=="status":out=journal.read(plan["launch_id"])
        else:
            need(a.execute and lc.read_json(a.plan)==plan,"explicit authorized execution of exact reviewed plan required")
            env=cfg["pg_dsn_env"];need(isinstance(env,str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}",env),"invalid database credential reference")
            dsn=os.environ.get(env);need(dsn,"durable PostgreSQL serving gate required")
            from serving_plane import ServingPlane
            plane=ServingPlane(cfg["serving_plane"],cfg["tenant_ids"],pg_dsn=dsn)
            from serving_runtime import KubeServingRuntime
            runtime=KubeServingRuntime(plane,context=template["context"],namespace=template["namespace"],
                                      pool_review_sha256=template["pool"]["review_sha256"],execute=True)
            flow=LaunchWorkflow(journal,cfg["artifact_source_root"],cfg["repository_root"],
                                KubernetesLaunchAdapter(endpoint,runtime),runtime,plane.gate_status)
            out=flow.run(plan,wait_seconds=a.wait_seconds,confirm_launch_sha256=a.confirm_launch_sha256,endpoint=endpoint,template=template,controller_id=controller)
        print(json.dumps(out,indent=2,sort_keys=True))
        return 0 if a.command!="run" or out["phase"]=="active" else 2 if out["phase"] in TERMINAL else 3
    except (OSError,ValueError,KeyError,TypeError,RuntimeError) as e:
        print(json.dumps({"error":"launch operation refused/unavailable; inspect durable journal and reviewed configuration"}))
        return 2
    finally:
        if plane:plane.close()
if __name__=="__main__":raise SystemExit(main())

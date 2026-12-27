"""Operator-owned concrete P0 runtime: reviewed Kubernetes + durable serving gate.
Read-only by default. No cloud account, shell, tenant-provided URL or auto-login.
One controller per service; use explicit execute and reviewed pool digest.
"""
import argparse,concurrent.futures,json,os,re,subprocess,time
from pathlib import Path
from serving_plane import ServingPlane
from serving_controller import current,replica_identity,StateStore
import serving_lifecycle as lc
import serving_gate as sg
from serving_launch import KubernetesLaunchAdapter

MAX_OBSERVE=16*1024*1024
KINDS={"deployment":"Deployment","deployments":"Deployment","service":"Service","services":"Service",
       "networkpolicy":"NetworkPolicy","networkpolicies":"NetworkPolicy","replicasets":"ReplicaSet","replicaset":"ReplicaSet",
       "pods":"Pod","pod":"Pod","endpointslices":"EndpointSlice","endpointslice":"EndpointSlice"}
RECEIPT_FIELDS={"replica","identity_sha256","controller_id","state","revision","fence","updated","inflight","uncertain"}

def require(ok,message):
    if not ok:raise ValueError(message)
def read(path):
    p=Path(path);require(p.is_file() and not p.is_symlink() and p.stat().st_size<=MAX_OBSERVE,"trusted bounded config required")
    return lc.read_json(p)

class KubeServingRuntime:
    def __init__(self,plane,*,context,namespace,pool_review_sha256,execute=False,runner=None,probe=None,clock=time.time):
        require(type(execute) is bool and lc.CONTEXT.fullmatch(context) and lc.DNS.fullmatch(namespace) and lc.HASH.fullmatch(pool_review_sha256),"explicit reviewed context, namespace and pool required")
        self.plane=plane;self.context=context;self.namespace=namespace;self.pool=pool_review_sha256;self.execute=execute;self.runner=runner;self.probe=probe;self.clock=clock
    def _run(self,cmd,payload=None):
        # All actual invocations are fixed allowlisted kubectl operations from
        # the lifecycle module; no command or context from untrusted HTTP.
        require(cmd[:5]==["kubectl","--context",self.context,"--namespace",self.namespace],"context or namespace mismatch")
        if self.runner:return self.runner(cmd,payload)
        r=subprocess.run(cmd,input=json.dumps(payload) if payload else None,text=True,capture_output=True,timeout=30,check=True)
        require(len(r.stdout.encode())<=MAX_OBSERVE,"oversized cluster observation")
        return {"ok":True} if "apply" in cmd else (json.loads(r.stdout) if r.stdout.strip() else {})
    def _spec(self,plan,rid):
        s=lc.validate_spec(plan["spec"])
        require(plan==lc.plan_service(s,plan.get("previous")) and s["context"]==self.context and s["namespace"]==self.namespace and s["pool"]["review_sha256"]==self.pool,"reviewed plan context or pool mismatch")
        require(rid in self.plane.managed,"replica not enrolled in managed router")
        gate=self.plane.gate_status(rid);slot=next(x for x in s["slots"] if x["replica"]==rid)
        endpoint=self.plane.replicas[rid];expected_origin=f"https://{lc.deployment_name(s,slot)}.{s['namespace']}.svc:8443"
        require(gate["identity_sha256"]==replica_identity(s,rid),"reviewed runtime identity mismatch")
        require(endpoint["endpoint"].rstrip("/")==expected_origin and endpoint["model"]==s["profile"] and endpoint["upstream_model"]==s["profile"] and endpoint["engine"]==s["engine"],"reviewed private model endpoint mismatch")
        require(slot.get("cluster_ip") and slot["cluster_ip"]==endpoint.get("connect_ip"),"managed service needs reviewed reserved ClusterIP matching TLS pin")
        return s,slot,endpoint
    def _snapshot(self):
        values=self._run(["kubectl","--context",self.context,"--namespace",self.namespace,"--request-timeout=10s","get","deployments,services,networkpolicies,replicasets,pods,endpointslices","-o","json"])
        items=values.get("items")
        require(type(items) is list and len(items)<=4096,"bounded Kubernetes List required")
        require(all(type(x) is dict and x.get("kind") in set(KINDS.values()) and x.get("metadata",{}).get("namespace")==self.namespace for x in items),"unexpected namespace/kind in observer")
        return items
    @staticmethod
    def _match(items,kind,selector=None,name=None):
        selected=[x for x in items if x["kind"]==kind and (name is None or x["metadata"].get("name")==name)]
        if selector:
            pairs=[x.split("=",1) for x in selector.split(",")]
            require(all(len(x)==2 for x in pairs),"unsupported selector")
            selected=[x for x in selected if all(x.get("metadata",{}).get("labels",{}).get(k)==v for k,v in pairs)]
        return selected
    def _cache_runner(self,items):
        def run(cmd,payload):
            require(payload is None and cmd[:5]==["kubectl","--context",self.context,"--namespace",self.namespace] and "get" in cmd,"observer is read-only")
            args=cmd[cmd.index("get")+1:];kind=KINDS[args[0]]
            rest=args[1:]
            if "-l" in rest:return {"items":self._match(items,kind,selector=rest[rest.index("-l")+1])}
            name=rest[0];matches=self._match(items,kind,name=name)
            require(len(matches)<=1,"ambiguous named resource")
            return matches[0] if matches else {}
        return run
    def observe_plan_replica(self,plan,rid,items=None):
        s,slot,endpoint=self._spec(plan,rid)
        if items is None:items=self._snapshot()
        name=lc.deployment_name(s,slot);expected=rid in lc.active_slots(s)
        from serving_controller import replica_identity
        base={"replica":rid,"identity_sha256":replica_identity(s,rid),"plan_sha256":plan["plan_sha256"],"observed_at":self.clock()}
        byname=self._match(items,"Deployment",name=name)
        label=lc.LABEL+"="+s["name"]+","+lc.WORKER+"="+rid
        live=[x for x in self._match(items,"Pod",selector=label) if x.get("status",{}).get("phase") not in ("Succeeded","Failed")]
        slices=self._match(items,"EndpointSlice",selector="kubernetes.io/service-name="+name)
        ready_eps=[e for x in slices for e in x.get("endpoints",[]) if e.get("conditions",{}).get("ready") is True]
        if not byname:
            # Definitive absence requires no owned or rogue matching live pods/endpoints.
            if live or ready_eps:return {**base,"state":"conflict"}
            services=self._match(items,"Service",name=name)
            if services:
                wanted=next(x for x in plan["manifest"]["items"] if x["kind"]=="Service" and x["metadata"]["name"]==name)
                if len(services)!=1 or not lc._contains(services[0].get("spec",{}),wanted["spec"]) or services[0].get("metadata",{}).get("labels")!=wanted["metadata"]["labels"]:return {**base,"state":"conflict"}
            return {**base,"state":"absent","observed_stopped":True}
        if len(byname)!=1:return {**base,"state":"conflict"}
        adapter=KubernetesLaunchAdapter(endpoint,None,runner=self._cache_runner(items),probe=self.probe)
        fake_plan={"replica":rid,"identity_sha256":base["identity_sha256"],"lifecycle_plan":plan,"rollback_plan":plan}
        obs=adapter.observe(fake_plan,stopping=not expected)
        if obs.get("state")=="ready":
            # Pod's resolved image identity must be verified, not just declarative tag.
            # Compare exact approved manifest digest (multiarch/config IDs that differ
            # are held until operator approves the actual reviewed digest).
            if len(live)!=1:return {**base,"state":"conflict"}
            statuses=live[0].get("status",{}).get("containerStatuses",[])
            approved=s["image"].rsplit("@",1)[1]
            if len(statuses)!=1 or not (statuses[0].get("imageID","").endswith("@"+approved) or statuses[0].get("imageID","")==approved):
                return {**base,"state":"conflict"}
        return obs
    def observe(self,state):
        s=current(state);require(s["context"]==self.context and s["namespace"]==self.namespace and s["pool"]["review_sha256"]==self.pool,"controller context mismatch")
        old=lc.plan_service(s)
        target=lc.plan_service(state["wave"]["target_state"]["history"][-1]["spec"],s) if state.get("wave") else old
        started=time.monotonic();items=self._snapshot()
        probes=self.plane.router.refresh_health([x["replica"] for x in s["slots"]],timeout_seconds=5)
        pmap={x["id"]:x for x in probes}
        def one(slot):
            rid=slot["replica"];gate=self.plane.gate_status(rid)
            name=lc.deployment_name(s,slot);d=self._match(items,"Deployment",name=name)
            observed=d[0].get("spec",{}).get("replicas") if len(d)==1 else 0 if not d else None
            prefer=target if state.get("wave") and rid==state["wave"]["replica"] and observed==int(rid in lc.active_slots(target["spec"])) else old
            try:obs=self.observe_plan_replica(prefer,rid,items)
            except Exception:obs={"state":"conflict"}
            act=gate["state"];p=pmap.get(rid,{})
            verified=obs.get("state")=="ready" and obs.get("model_identity_verified") is True
            stopped=obs.get("state") in ("absent","stopped")
            approved=(obs.get("state") not in ("conflict","unknown","failed") and observed in (0,1) and gate["apply_intent"] is None and gate["identity_sha256"]==replica_identity(s,rid))
            # No unknown read can be treated as safe stopped, even if desired is 0.
            if observed==0 and not stopped:approved=False
            row={"approved":bool(approved),"identity_sha256":gate["identity_sha256"],"identity_verified":verified,"healthy":bool(verified and p.get("healthy")),"kubernetes_desired":observed if observed in (0,1) else 1,"kubernetes_ready":1 if verified else 0,"private_service":obs.get("private_service") is True,"admission":"disabled" if act=="applying" else act,"inflight":gate["inflight"],"uncertain":gate["uncertain"],"gate_fence":gate["fence"],"gate_revision":gate["revision"],"controller_id":gate["controller_id"]}
            return rid,row,p
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16,len(s["slots"]))) as workers:result=list(workers.map(one,s["slots"]))
        require(time.monotonic()-started<=25,"cluster observation exceeded fresh action window")
        rows={rid:r for rid,r,p in result}
        running=waiting=0
        for rid,r,p in result:
            if r["admission"]!="active":continue
            # Unknown queue metrics cannot authorize autoscaling. In-flight
            # durable receipts independently protect downscale.
            require(type(p.get("observed_running")) is int and type(p.get("observed_waiting")) is int,"reviewed actual queue metrics required")
            running+=max(p["observed_running"],r["inflight"]);waiting+=p["observed_waiting"]
        return {"source":"operator_actual","observed_at":self.clock(),"generation":state["lifecycle"]["generation"],"running":running,"waiting":waiting,"replicas":rows}
    def reconcile_apply(self,action,confirm_action_id):
        """No cluster mutation. Explicitly reconcile an uncertain apply only
        after exact previous/target ownership and readiness/stop observation.
        The replica stays denied; the controller/launcher reconciles its journal
        separately. Ambiguous partial state remains held.
        """
        require(confirm_action_id==action["action_id"] and self.execute is True,"explicit operator apply reconciliation required")
        plan=action["plan"];rid=action["replica"];self._spec(plan,rid)
        cur=self.plane.gate_status(rid);intent=cur["apply_intent"]
        require(intent and intent["action_id"]==confirm_action_id and intent["plan_sha256"]==plan["plan_sha256"] and intent["fence"]==action["fence"] and not cur["inflight"] and not cur["uncertain"],"apply intent or drain mismatch")
        target=self.observe_plan_replica(plan,rid)
        desired=rid in lc.active_slots(plan["spec"])
        matched=target["state"]==("ready" if desired else "stopped")
        if not matched and plan.get("previous"):
            prior=lc.plan_service(plan["previous"]);o=self.observe_plan_replica(prior,rid)
            was_active=rid in lc.active_slots(prior["spec"])
            matched=o["state"]==("ready" if was_active else "stopped") or (not was_active and o["state"]=="absent")
        if not matched and not plan.get("previous") and target["state"]=="absent":matched=True
        require(matched,"actual state still ambiguous; preserve apply hold")
        return sg.finish_apply(self.plane.ledger,action,confirmed=True,reconcile=True)
    def _error(self,action,outcome,code):
        return {"action_id":action["action_id"],"fence":action["fence"],"outcome":outcome,"receipt":{"code":code}}
    def __call__(self,action):
        if action.get("source")!="operator_actual" or self.execute is not True:return self._error(action,"rejected","live_runtime_not_enabled")
        if not 0<=self.clock()-action.get("observed_at",self.clock())<=30:return self._error(action,"rejected","stale_observation")
        try:
            plan=action["plan"];rid=action["replica"];self._spec(plan,rid)
            require(action["plan_sha256"]==plan["plan_sha256"] and action["identity_sha256"]==replica_identity(plan["spec"],rid),"action identity mismatch")
            if action["verb"] in ("activate","stop","deny"):
                fields=("action_id","fence","verb","replica","identity_sha256","plan_sha256","expected_revision","controller_id")
                a={k:action[k] for k in fields}
                if action["verb"]!="deny":
                    o=self.observe_plan_replica(plan,rid)
                    require(o["state"]==("ready" if action["verb"]=="activate" else "stopped"),"fresh exact engine observation required")
                    a["evidence"]={k:o[k] for k in ("observed_at","identity_sha256","plan_sha256","kubernetes_ready","private_service","observed_stopped") if k in o}
                result=self.plane.gate(a)
                if result["outcome"]=="confirmed":result["receipt"]={k:result["receipt"][k] for k in RECEIPT_FIELDS}
                return result
            require(action["verb"]=="apply" and action["phase"] in ("apply_start","apply_stop"),"unsupported live action")
            target=next(a for a in plan["actions"] if a["replica"]==rid)
            require(target["action"]==("start" if action["phase"]=="apply_start" else "stop"),"unexpected deployment direction")
            if action["phase"]=="apply_stop":require(bool(action.get("drain_receipt")),"durable deny receipt required")
            if action["phase"]=="apply_start":
                prior=lc.plan_service(plan["previous"]) if plan.get("previous") else plan
                observed=self.observe_plan_replica(prior,rid)
                require(observed["state"] in (("absent","stopped") if plan.get("previous") else ("absent",)),"initial or scale-up ownership not clean")

            # For starts, verify actual absence/stop against prior plan (if any).
            # Stops use actual current gate drain and existing K8s apply safety checks.
            sg.begin_apply(self.plane.ledger,action)
        except (ValueError,KeyError,TypeError):return self._error(action,"rejected","precondition_failed")
        except Exception:return self._error(action,"uncertain","begin_apply_uncertain")
        # At this point PostgreSQL blocks all activation even if K8s commits only
        # partially. No retries, no unlocking on errors, one exact replica wave.
        try:
            output=lc.apply_service(plan,context=self.context,namespace=self.namespace,confirm_plan_sha256=action["plan_sha256"],confirm_pool_review_sha256=self.pool,execute=True,wave_replica=rid,confirm_router_drained_plan_sha256=action["plan_sha256"] if action["phase"]=="apply_stop" else None,runner=self._run)
            require(output["cluster_changed"] is True,"apply outcome unconfirmed")
            sg.finish_apply(self.plane.ledger,action,confirmed=True)
            return {"action_id":action["action_id"],"fence":action["fence"],"outcome":"confirmed","receipt":"kubernetes_apply_accepted"}
        except Exception:return self._error(action,"uncertain","apply_outcome_requires_reconciliation")

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--serving-config",required=True);p.add_argument("--postgres-env",required=True);p.add_argument("--controller-state",required=True);p.add_argument("--context",required=True);p.add_argument("--namespace",required=True);p.add_argument("--pool-review-sha256",required=True)
    p.add_argument("--execute",action="store_true",help="explicitly permit actual policy-bounded K8s writes")
    p.add_argument("--ticks",type=int,default=1);p.add_argument("--interval",type=int,default=10)
    p.add_argument("--reconcile-action-json",help="exact original apply action and plan for operator-only gate reconciliation")
    p.add_argument("--confirm-reconcile-action",help="exact durable action ID; requires --execute")
    a=p.parse_args(argv)
    require(1<=a.ticks<=10000 and 5<=a.interval<=120,"bounded controller tick count/interval required")
    cfg=read(a.serving_config);dsn=os.environ.get(a.postgres_env);require(dsn,"explicit dedicated serving PostgreSQL DSN required")
    plane=ServingPlane(cfg,cfg["tenant_policies"],pg_dsn=dsn)
    try:
        store=StateStore(a.controller_state)
        runtime=KubeServingRuntime(plane,context=a.context,namespace=a.namespace,pool_review_sha256=a.pool_review_sha256,execute=a.execute)
        if a.reconcile_action_json:
            require(a.confirm_reconcile_action,"explicit confirmation required")
            print(json.dumps(runtime.reconcile_apply(read(a.reconcile_action_json),a.confirm_reconcile_action),indent=2));return
        for i in range(a.ticks):
            state=store.read();obs=runtime.observe(state)
            if not a.execute:print(json.dumps({"scope":"read_only_observation","observation":obs}));return
            r=store.tick(obs,runtime,expected_revision=state["revision"])
            print(json.dumps({"reason":r["reason"],"revision":r["state"]["revision"],"action":r["action"],"hold":r["state"]["hold"]}),flush=True)
            if r["state"]["hold"] or i==a.ticks-1:return
            time.sleep(a.interval)
    finally:plane.close()
if __name__=="__main__":
    try:main()
    except (ValueError,KeyError,TypeError,OSError,json.JSONDecodeError) as exc:raise SystemExit("serving runtime refused: "+type(exc).__name__)

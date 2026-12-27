"""Local operator helper: exact stage + dedicated initial launch preflight/run."""
import argparse
import hashlib
import json
import os
import re
import sys
from model_install import ModelStore
from model_distribution import ArtifactRepository
import serving_lifecycle as lc
from serving_launch import LaunchJournal,LaunchWorkflow,KubernetesLaunchAdapter,make_launch_plan

def need(ok,msg="invalid reviewed rollout"):
    if not ok:raise ValueError(msg)
def digest(v):return hashlib.sha256(json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def configuration(cfg):
    needed={"schema","staging_root","stage_id","launch"}
    need(type(cfg) is dict and set(cfg)==needed and cfg["schema"]=="gf-model-rollout-v1")
    a=cfg["launch"]
    need(type(a) is dict and set(a)=={"schema","journal_root","artifact_source_root","repository_root","template","serving_plane","tenant_ids","pg_dsn_env","allow_rollback"} and a["schema"]=="gf-serving-launch-config-v1")
    template=lc.validate_spec(a["template"]);rid,=lc.active_slots(template)
    endpoint=a["serving_plane"]["router"]["replicas"][rid];managed=a["serving_plane"]["managed_replicas"][rid]
    return a,template,endpoint,managed

def preflight(cfg):
    a,spec,endpoint,managed=configuration(cfg)
    store=ModelStore(cfg["staging_root"],a["artifact_source_root"])
    record=store.plan({"stage_id":cfg["stage_id"]})
    plan=make_launch_plan(record,spec,endpoint,managed["controller_id"],allow_rollback=a["allow_rollback"],_require_verified=False)
    need(managed["identity_sha256"]==plan["identity_sha256"],"static admission identity differs")
    # Roots must exist; read-only preflight does not publish or start a Pod.
    ArtifactRepository(a["repository_root"]);LaunchJournal(a["journal_root"])
    out={"schema":"gf-model-rollout-plan-v1","stage_id":cfg["stage_id"],"install_plan_sha256":record["plan_sha256"],"artifact_id":record["artifact_id"],"artifact_bytes":record["bytes"],"artifact_files":record["files"],"launch":plan,"config_sha256":digest(cfg)}
    out["rollout_sha256"]=digest(out)
    return out

def install(cfg,approved,confirmation):
    a,spec,endpoint,managed=configuration(cfg)
    # Repeat complete preflight and compare the exact signed-off digest/body.
    expected=preflight(cfg)
    need(approved==expected and confirmation==expected["rollout_sha256"],"exact reviewed rollout confirmation required")
    store=ModelStore(cfg["staging_root"],a["artifact_source_root"])
    store.install({"stage_id":cfg["stage_id"]},expected["install_plan_sha256"])
    artifact=ArtifactRepository(a["artifact_source_root"]).verify(expected["artifact_id"])
    launch=make_launch_plan(artifact,spec,endpoint,managed["controller_id"],allow_rollback=a["allow_rollback"])
    need(launch==expected["launch"],"published artifact launch differs from review")
    return launch

def run(cfg,approved,confirmation,wait):
    # Install remains content-addressed/idempotent; the launch workflow's
    # durable journal and PostgreSQL gate own all external mutation/recovery.
    a,spec,endpoint,managed=configuration(cfg)
    env=a["pg_dsn_env"];need(isinstance(env,str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}",env))
    dsn=os.environ.get(env);need(dsn,"durable PostgreSQL gate required")
    need(type(wait) is int and 0<=wait<=600,"bounded wait required")
    launch=install(cfg,approved,confirmation)
    from serving_plane import ServingPlane
    from serving_runtime import KubeServingRuntime
    plane=ServingPlane(a["serving_plane"],a["tenant_ids"],pg_dsn=dsn)
    try:
        runtime=KubeServingRuntime(plane,context=spec["context"],namespace=spec["namespace"],pool_review_sha256=spec["pool"]["review_sha256"],execute=True)
        flow=LaunchWorkflow(LaunchJournal(a["journal_root"]),a["artifact_source_root"],a["repository_root"],KubernetesLaunchAdapter(endpoint,runtime),runtime,plane.gate_status)
        return flow.run(launch,wait_seconds=wait,confirm_launch_sha256=launch["launch_sha256"],endpoint=endpoint,template=spec,controller_id=managed["controller_id"])
    finally:plane.close()

def status(cfg):
    a,spec,_,_=configuration(cfg)
    # Status remains accessible after the local staging directory is archived.
    state=LaunchJournal(a["journal_root"]).read(spec["name"])
    if state is None:return {"phase":"not_started","launch_id":spec["name"]}
    return {"phase":state["phase"],"launch_id":spec["name"],"revision":state["revision"],"updated_at":state["updated_at"],"launch_sha256":state["plan"]["launch_sha256"]}

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--config",required=True)
    sub=p.add_subparsers(dest="verb",required=True);sub.add_parser("plan");sub.add_parser("status")
    for verb in ("install","run"):
        q=sub.add_parser(verb);q.add_argument("approved_plan");q.add_argument("--confirm-rollout-sha256",required=True);q.add_argument("--execute",action="store_true")
        if verb=="run":q.add_argument("--wait-seconds",type=int,default=60)
    args=p.parse_args(argv)
    try:
        cfg=lc.read_json(args.config)
        if args.verb=="plan":out=preflight(cfg)
        elif args.verb=="status":out=status(cfg)
        else:
            need(args.execute,"explicit execution required");approved=lc.read_json(args.approved_plan)
            out=install(cfg,approved,args.confirm_rollout_sha256) if args.verb=="install" else run(cfg,approved,args.confirm_rollout_sha256,args.wait_seconds)
        print(json.dumps(out,indent=2,sort_keys=True))
        return 0 if args.verb!="run" or out["phase"]=="active" else 2
    except (OSError,ValueError,TypeError,KeyError,RuntimeError):
        print("Rollout refused/unavailable; inspect the immutable plan and durable launch journal.",file=sys.stderr)
        return 2
if __name__=="__main__":raise SystemExit(main())

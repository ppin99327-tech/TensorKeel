"""Explicitly authorized disposable Kind node/Hub failure; never physical hardware."""
import argparse
import json
import http.client
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

N="gf-ha-ci"; CONTEXT="kind-gf-ha-ci"; CP="gf-ha-ci-control-plane"
WORKERS={"gf-ha-ci-worker","gf-ha-ci-worker2"}
LAST_PEERS=None


def k(*args):
    return subprocess.check_output(["kubectl","--context",CONTEXT,"--request-timeout=20s","-n",N,*args],
                                   text=True,timeout=25).strip()


def obj(*args):
    return json.loads(k(*args,"-o","json"))


def until(fn,seconds,description):
    end=time.monotonic()+seconds;last_error=None
    while time.monotonic()<end:
        try:
            value=fn()
            if value:return value
        except (OSError,ValueError,KeyError,subprocess.CalledProcessError,subprocess.TimeoutExpired) as exc:
            last_error=type(exc).__name__
        time.sleep(2)
    raise RuntimeError("timeout: "+description+" last_error="+str(last_error))


def primary():
    return (obj("get","cluster","gf-postgres").get("status") or {}).get("currentPrimary")


def ready_pod(p):
    return not p["metadata"].get("deletionTimestamp") and any(
        c["type"]=="Ready" and c["status"]=="True" for c in (p["status"].get("conditions") or []))


def bound_hub(exclude=()):
    return next((p for p in obj("get","pods","-l","app=gf-hub")["items"]
                 if p["metadata"]["uid"] not in exclude and p["spec"]["nodeName"]==CP and ready_pod(p)),None)


def forward(pod,port):
    return subprocess.Popen(["kubectl","--context",CONTEXT,"-n",N,"port-forward","--address","127.0.0.1",
                             "pod/"+pod,f"{port}:8090"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)


def call(port,path,body=None,idem="ha-ci-default",token="RESEARCH_TOKEN",timeout=5):
    req=urllib.request.Request(f"http://127.0.0.1:{port}"+path,data=json.dumps(body).encode() if body else None,
        headers={"Authorization":"Bearer "+os.environ[token],"Content-Type":"application/json","Idempotency-Key":idem})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=timeout) as r:return json.load(r)


def submit(port,key,x,timeout=5):
    return call(port,"/v1/jobs",{"profile":"matmul","payload":{"op":"matmul","a":[[x]],"b":[[3]]}},key,timeout=timeout)["id"]


def get_job(port,jid,x,timeout=5):
    r=call(port,"/v1/jobs/"+jid,timeout=timeout)
    if r["status"]=="succeeded":
        assert r["result"]==[[3*x]],"incorrect reference result"
        return r
    if r["status"] not in ("queued","running"):raise AssertionError(r["status"])
    return None


def transient_failure(exc):
    if isinstance(exc,urllib.error.HTTPError):
        if exc.code in (502,503,504):return "HTTP_"+str(exc.code)
        return None
    if isinstance(exc,(TimeoutError,ConnectionError,urllib.error.URLError,http.client.RemoteDisconnected)):
        return type(exc).__name__
    return None


def wait_api(fn,seconds,description):
    """Poll a read or one fixed idempotent submission; never retry contract errors."""
    start=time.monotonic();end=start+seconds;transient={};attempts=0
    while time.monotonic()<end:
        attempts+=1
        try:
            value=fn(min(5,end-time.monotonic()))
            if value and time.monotonic()<=end:
                return value,{"attempts":attempts,"temporary_failures":transient,"elapsed_s":round(time.monotonic()-start,3)}
        except (OSError,http.client.RemoteDisconnected) as exc:
            label=transient_failure(exc)
            if label is None:raise
            transient[label]=transient.get(label,0)+1
            print("Temporary API failure:",description,label,flush=True)
        time.sleep(min(2,max(0,end-time.monotonic())))
    raise RuntimeError("API deadline: "+description+" temporary_failures="+str(transient))


def verify_committed(port,jobs,seconds=60):
    """Check acknowledged receipts within one fixed window; never forgive data loss.

    HTTP timeouts, connection loss and explicit temporary gateway failures can be
    retried, but only with the original idempotency key and payload. Missing or
    pending committed jobs, incorrect identities/results and authorization or
    contract errors fail immediately. The elapsed outage remains evidence.
    """
    begin=time.monotonic();end=begin+seconds;observations=[]
    for key,(jid,x) in jobs.items():
        for phase in ("receipt_read","idempotency_replay"):
            attempts=0;transient={}
            while True:
                left=end-time.monotonic()
                if left<=0:
                    raise RuntimeError("post-failover receipt deadline: "+phase+" transient="+str(transient))
                attempts+=1
                try:
                    if phase=="receipt_read":
                        row=get_job(port,jid,x,timeout=min(5,left))
                        assert row is not None,"acknowledged job regressed to nonterminal state"
                        assert row.get("id")==jid,"wrong receipt identity"
                    else:
                        assert submit(port,key,x,timeout=min(5,left))==jid,"idempotency receipt changed"
                    if time.monotonic()>end:raise RuntimeError("post-failover receipt deadline: "+phase)
                    break
                except (OSError,http.client.RemoteDisconnected) as exc:
                    label=transient_failure(exc)
                    if label is None:raise
                transient[label]=transient.get(label,0)+1
                print("Temporary post-failover receipt failure:",phase,label,flush=True)
                time.sleep(min(2,max(0,end-time.monotonic())))
            observations.append({"phase":phase,"attempts":attempts,"temporary_failures":transient})
    return {"elapsed_seconds":round(time.monotonic()-begin,3),"deadline_seconds":seconds,"observations":observations}


def peers_ready(port):
    global LAST_PEERS
    peers=call(port,"/admin/summary",token="ADMIN_TOKEN")["workers"]
    state={v["id"]:v["state"] for v in peers}
    if state!=LAST_PEERS:print("Worker states:",state,flush=True);LAST_PEERS=state
    return len(peers)==2 and all(x["state"]=="ready" for x in peers)


def verify_disposable_node(node):
    """Require current named Kind cluster, exact node list and Docker ownership labels."""
    assert subprocess.check_output(["kubectl","config","current-context"],text=True,timeout=10).strip()==CONTEXT
    assert node in WORKERS
    names=set(subprocess.check_output(["kind","get","nodes","--name",N],text=True,timeout=10).splitlines())
    assert names==WORKERS|{CP},names
    d=json.loads(subprocess.check_output(["docker","inspect",node],text=True,timeout=10))[0]
    labels=d["Config"]["Labels"]
    assert labels["io.x-k8s.kind.cluster"]==N and labels["io.x-k8s.kind.role"]=="worker"
    assert d["State"]["Running"] is True


def node_ready(node):
    row=obj("get","node",node)
    return any(c["type"]=="Ready" and c["status"]=="True" for c in (row["status"].get("conditions") or []))


def pg_sql(pod,query):
    return k("exec",pod,"--","psql","-X","-U","postgres","-d","postgres","-Atqc",query)


def service_primary(pod):
    rows=obj("get","endpointslices","-l","kubernetes.io/service-name=gf-postgres-rw").get("items") or []
    # A real Kubernetes EndpointSlice may briefly serialize endpoints as
    # null during operator promotion. This is an unavailable interval, not
    # a pass or a fatal test-harness exception; wait for the exact new
    # ready target and independently verify that SQL says it is writable.
    ready={(e.get("targetRef") or {}).get("name") for s in rows for e in (s.get("endpoints") or [])
           if (e.get("conditions") or {}).get("ready") is True}
    return ready=={pod} and pg_sql(pod,"SELECT pg_is_in_recovery()")=="f"


def stable_cluster():
    """Require real writable primary, two streaming quorum standbys on distinct nodes."""
    c=obj("get","cluster","gf-postgres")
    status=c.get("status") or {}
    p=status.get("currentPrimary")
    if not p or status.get("readyInstances")!=3:return None
    pg=obj("get","pods","-l","cnpg.io/cluster=gf-postgres").get("items") or []
    if len(pg)!=3 or len({x["spec"]["nodeName"] for x in pg})!=3 or not all(ready_pod(x) for x in pg):return None
    if not service_primary(p):return None
    others=[x["metadata"]["name"] for x in pg if x["metadata"]["name"]!=p]
    if not all(pg_sql(x,"SELECT pg_is_in_recovery()")=="t" for x in others):return None
    q=pg_sql(p,"SELECT count(*) FROM pg_stat_replication WHERE state='streaming' AND sync_state IN ('sync','quorum')")
    if int(q)!=2:return None
    return {"primary":p,"pods":{x["metadata"]["name"]:x["spec"]["nodeName"] for x in pg},
            "streaming_quorum_standbys":2,"postgres_version":pg_sql(p,"SHOW server_version"),
            "images":sorted({c["imageID"] for x in pg for c in x["status"].get("containerStatuses",[]) if c.get("imageID")})}


def free_port():
    with socket.socket() as s:s.bind(("127.0.0.1",0));return s.getsockname()[1]


def stop_forward(p):
    if p is not None and p.poll() is None:
        p.terminate()
        try:p.wait(timeout=10)
        except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-disposable-kind",action="store_true",required=True)
    parser.add_argument("--output",type=Path)
    parser.add_argument("--round-id",choices=("1","2","3"),default="1")
    parser.add_argument("--reuse-seconds",type=int,choices=(0,30),default=0)
    parser.add_argument("--max-degraded-seconds",type=int,choices=(120,180,240),default=180)
    a=parser.parse_args(argv)
    before=until(stable_cluster,60,"initial 3-node primary / synchronous streaming quorum")
    old=before["primary"];node=before["pods"][old];verify_disposable_node(node)
    hub=until(bound_hub,40,"control-plane Hub ready")
    hub_name=hub["metadata"]["name"];hub_uid=hub["metadata"]["uid"]
    port=free_port();pf=forward(hub_name,port);stopped=False
    try:
        until(lambda:call(port,"/readyz").get("ready") is True,30,"ready endpoint")
        until(lambda:peers_ready(port),60,"both workers registered")
        jobs={}
        for i in (7,13,19):
            key="before-failure-"+str(i)
            jid=submit(port,key,i)
            until(lambda:get_job(port,jid,i),60,"committed pre-failure job")
            assert submit(port,key,i)==jid
            jobs[key]=(jid,i)
        print("Three pre-failure committed results verified",flush=True)
        # Recheck ownership immediately before mutating only the test container.
        verify_disposable_node(node)
        begin=time.monotonic()
        stopped=True
        subprocess.run(["docker","stop","-t","2",node],check=True,timeout=30)
        print("Stopped disposable primary node:",node,flush=True)
        milestones={}
        until(lambda:not node_ready(node),90,"Kubernetes Node Ready false/unknown")
        milestones["node_not_ready_s"]=round(time.monotonic()-begin,3)
        new=until(lambda:(p if (p:=primary()) and p!=old else None),180,"CNPG automatic promotion")
        milestones["new_primary_s"]=round(time.monotonic()-begin,3)
        until(lambda:service_primary(new),60,"rw EndpointSlice switched and SQL primary writable")
        milestones["writable_endpoint_s"]=round(time.monotonic()-begin,3)
        _,ready_recovery=wait_api(lambda timeout:call(port,"/readyz",timeout=timeout).get("ready") is True,120,"Hub ready after CNPG endpoint switch")
        milestones["first_hub_ready_s"]=round(time.monotonic()-begin,3)
        recovered_receipts=verify_committed(port,jobs)
        milestones["all_committed_receipts_s"]=round(time.monotonic()-begin,3)
        key="during-failure";jid,submit_recovery=wait_api(lambda timeout:submit(port,key,11,timeout),60,"fresh keyed submit with node stopped")
        _,compute_recovery=wait_api(lambda timeout:get_job(port,jid,11,timeout),90,"degraded CPU task")
        jobs[key]=(jid,11)
        # Same key must still resolve to one successful committed job while node remains stopped.
        degraded_receipt=verify_committed(port,{key:jobs[key]},seconds=30)
        assert not node_ready(node),"failed-node condition disappeared before degraded verification"
        elapsed=round(time.monotonic()-begin,3)
        milestones["fresh_degraded_commit_and_replay_s"]=elapsed
        print("CNPG measured milestones",json.dumps(milestones),flush=True)
        assert elapsed<=a.max_degraded_seconds,"degraded recovery RTO threshold exceeded"
        print("Automatic CNPG failover, persisted receipts and degraded compute verified",flush=True)
        subprocess.run(["docker","start",node],check=True,timeout=30);stopped=False
        until(lambda:node_ready(node),120,"old Kubernetes node Ready after restart")
        restored=until(stable_cluster,180,"three database instances and streaming quorum restored")
        milestones["three_streaming_instances_restored_s"]=round(time.monotonic()-begin,3)
        # Independent deletion of the surviving control-plane Hub; a new UID
        # must serve all persisted jobs, not the original Pod.
        k("delete","pod",hub_name,"--wait=false");stop_forward(pf);pf=None
        successor=until(lambda:bound_hub((hub_uid,)),150,"replacement Hub Ready")
        pf=forward(successor["metadata"]["name"],port)
        until(lambda:call(port,"/readyz").get("ready") is True,30,"replacement Hub readiness")
        replacement_receipts=verify_committed(port,jobs)
        milestones["replacement_hub_all_receipts_s"]=round(time.monotonic()-begin,3)
        result={"round_id":a.round_id,"pg_reuse_seconds":a.reuse_seconds,"rto_threshold_seconds":a.max_degraded_seconds,
                "milestones":milestones,"recovery_observations":{"readiness":ready_recovery,"submission":submit_recovery,"completion":compute_recovery},"degraded_key_recheck":degraded_receipt,"scope":"actual three logical Kind nodes on one hosted VM; real Kubernetes Pod and CNPG automatic failover; no physical fault domains, GPU or geographically independent storage",
                "initial":before,"stopped_primary_node":node,"node_not_ready_observed":True,
                "automatic_new_primary":new,"rw_endpointslice_and_sql_writable":True,
                "acknowledged_pre_failure_jobs_preserved":3,"degraded_new_jobs":1,
                "degraded_elapsed_s":elapsed,"restored":restored,"replacement_hub_uid_changed":True,
                "replacement_hub_persisted_jobs":len(jobs),"idempotency_preserved":True,"post_promotion_receipts":recovered_receipts,
                "replacement_receipts":replacement_receipts,"passed":True}
        if a.output:a.output.write_text(json.dumps(result,indent=2)+"\n")
        print(json.dumps(result,indent=2))
    except BaseException:
        # Capture non-secret control facts *while failure is still present*.
        # Do not emit Secret data or request/DSN credentials.
        for args in (("get","pods","-o","wide"),("get","nodes","-o","wide"),("get","endpointslices","-l","kubernetes.io/service-name=gf-postgres-rw","-o","wide")):
            try: print(k(*args),flush=True)
            except (OSError,subprocess.CalledProcessError,subprocess.TimeoutExpired):pass
        raise
    finally:
        stop_forward(pf)
        if stopped:subprocess.run(["docker","start",node],check=False,timeout=30)


if __name__=="__main__":main()


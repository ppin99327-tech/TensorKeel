"""Offline SQLite 0.14 -> 0.15 handoff (same schema, unchanged development policy).

No live migration, no automatic source restart, no commercial approval migration.
Source and target must be on local POSIX storage with all Hubs and Workers stopped.
"""
import argparse,contextlib,fcntl,json,os,sqlite3,time,uuid
from pathlib import Path
from sqlite_security import connect_checked,check_schema

@contextlib.contextmanager
def locked(path):
    with open(str(path)+".lock","a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield

def meta(c,key):
    r=c.execute("SELECT v FROM hub_meta WHERE k=?",(key,)).fetchone()
    return r[0] if r else None

def put(c,key,value):
    c.execute("INSERT INTO hub_meta VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(key,value))

def check(c):
    check_schema(c,"hub")
    if c.execute("PRAGMA integrity_check").fetchone()[0]!="ok":raise ValueError("integrity check failed")
    if not meta(c,"policy_hash"):raise ValueError("not an initialized Hub")
    cols={r[1] for r in c.execute("PRAGMA table_info(jobs)")}
    if not {"result_ref","organization","lost_attempts","completion_deadline"}<=cols:raise ValueError("requires 0.14-compatible schema")
    for t in ("hardware_faults","hardware_receipts","cache_inventory","monitor_samples","llm_stats","job_events"):
        if not c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(t,)).fetchone():raise ValueError("missing table "+t)
    if c.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','running')").fetchone()[0] or c.execute("SELECT COUNT(*) FROM batches WHERE state='active'").fetchone()[0]:raise ValueError("drain queued and running jobs first")

def stage(source,target,confirm_stopped=False):
    if not confirm_stopped:raise ValueError("operator must stop ingress, all Hubs and Workers")
    source,target=Path(source).resolve(),Path(target).resolve()
    if not source.is_file() or target.exists() or source==target:raise ValueError("existing source and NEW target required")
    uid=str(uuid.uuid4())
    with locked(source),locked(target):
        with contextlib.closing(connect_checked(source,"hub")) as s:
            check(s)
            if meta(s,"dr_guard") or meta(s,"schema_version"):raise ValueError("source already fenced or not legacy")
            # Complete the new file before fencing source. Target remains locked and
            # guarded; a crash before source fencing cannot activate the target.
            staging=target.with_name("."+target.name+".staging-"+uid)
            fd=os.open(staging,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
            with contextlib.closing(connect_checked(staging,"hub",allow_partial=True)) as d:
                s.backup(d);check(d)
                with d:
                    put(d,"dr_guard","upgrade-target:"+uid)
                    put(d,"schema_version","1")
                    now=time.time()
                    d.execute("INSERT INTO worker_departures(worker,session,departed) SELECT id,session,? FROM peers WHERE session IS NOT NULL ON CONFLICT DO NOTHING",(now,))
                    d.execute("INSERT INTO worker_departures(worker,session,departed) SELECT DISTINCT worker,session,? FROM batches WHERE worker IS NOT NULL AND session IS NOT NULL ON CONFLICT DO NOTHING",(now,))
                    d.execute("UPDATE peers SET state=CASE WHEN state='quarantined' THEN state ELSE 'offline' END,active=NULL,session=NULL")
                    d.execute("DELETE FROM inventory");d.execute("DELETE FROM cache_inventory")
            # Publish only a fully committed, guarded target. Source is still
            # usable if publishing fails; target cannot start before promotion.
            os.link(staging,target)
            staging.unlink()
            with s:put(s,"dr_guard","upgrade-source:"+uid)
    return {"upgrade_id":uid,"source_fenced":True,"target_fenced":True,"warning":"operator attestation; same policy/storage only; no live or commercial migration"}

def transition(source,target,uid,action,confirm_stopped=False):
    if not confirm_stopped:raise ValueError("operator must attest both sites stopped")
    source,target=Path(source).resolve(),Path(target).resolve()
    if source==target or not source.is_file() or not target.is_file():raise ValueError("two existing databases required")
    with locked(source),locked(target),contextlib.closing(connect_checked(source,"hub")) as s,contextlib.closing(connect_checked(target,"hub")) as d:
        if meta(s,"dr_guard")!="upgrade-source:"+uid or meta(d,"dr_guard")!="upgrade-target:"+uid:raise ValueError("upgrade ID or phase mismatch; cannot roll back after promotion")
        check(s);check(d)
        if meta(s,"policy_hash")!=meta(d,"policy_hash"):raise ValueError("policy mismatch")
        if action=="promote":
            with d:d.execute("DELETE FROM hub_meta WHERE k='dr_guard'")
            return {"promoted":True,"source_remains_fenced":True}
        if action=="abort":
            # Target remains fenced permanently; original is the only active ledger.
            with s:s.execute("DELETE FROM hub_meta WHERE k='dr_guard'")
            return {"aborted":True,"target_remains_fenced":True}
        raise ValueError("invalid action")

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=["stage","promote","abort"]);p.add_argument("--source",required=True);p.add_argument("--target",required=True);p.add_argument("--upgrade-id");p.add_argument("--confirm-all-stopped",action="store_true");a=p.parse_args()
    print(json.dumps(stage(a.source,a.target,a.confirm_all_stopped) if a.action=="stage" else transition(a.source,a.target,a.upgrade_id,a.action,a.confirm_all_stopped),indent=2))

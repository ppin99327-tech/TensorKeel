"""Durable admission controls for reviewed dedicated serving replicas.
Called from trusted controller/launcher on the same transaction-serialized ledger
as request binding. No public mutation endpoint, no URL input.
"""
import hashlib,json,math,re,uuid
ID=re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
SHA=re.compile(r"^[0-9a-f]{64}$")
GATE_DDL="""
CREATE TABLE IF NOT EXISTS gf_serving_replica_gate(replica TEXT PRIMARY KEY,identity_sha256 TEXT NOT NULL,controller_id TEXT NOT NULL,state TEXT NOT NULL,revision INTEGER NOT NULL,fence INTEGER NOT NULL,updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_gate_receipts(id TEXT PRIMARY KEY,replica TEXT NOT NULL,digest TEXT NOT NULL,fence INTEGER NOT NULL,plan_sha256 TEXT NOT NULL,receipt TEXT NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_apply_intent(replica TEXT PRIMARY KEY,action_id TEXT NOT NULL UNIQUE,prior_state TEXT NOT NULL,plan_sha256 TEXT NOT NULL,fence INTEGER NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_apply_history(action_id TEXT PRIMARY KEY,replica TEXT NOT NULL,plan_sha256 TEXT NOT NULL,fence INTEGER NOT NULL,completed REAL NOT NULL);
"""
def canon(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
def isid(v):return isinstance(v,str) and ID.fullmatch(v)
def ishash(v):return isinstance(v,str) and SHA.fullmatch(v)
def integer(v,lo,hi):return type(v) is int and lo<=v<=hi
class GateError(ValueError):
    def __init__(self,code):super().__init__(code);self.code=code
def check(ok,code):
    if not ok:raise GateError(code)
def validate_managed(config,replicas):
    managed=config.get("managed_replicas",{})
    check(type(managed) is dict and set(managed)<=set(replicas),"unknown_managed_replica")
    for v in managed.values():
        check(type(v) is dict and set(v)=={"identity_sha256","controller_id"} and ishash(v["identity_sha256"]) and isid(v["controller_id"]),"managed_identity_required")
    return managed

def initialize(ledger,config):
    for rid,v in config.get("managed_replicas",{}).items():
        ledger.db.execute("INSERT INTO gf_serving_replica_gate VALUES(?,?,?,?,?,?,?) ON CONFLICT(replica) DO NOTHING",
                          (rid,v["identity_sha256"],v["controller_id"],"inactive",0,0,ledger.now()))
        row=ledger.db.execute("SELECT identity_sha256,controller_id FROM gf_serving_replica_gate WHERE replica=?",(rid,)).fetchone()
        check(row and row[0]==v["identity_sha256"] and row[1]==v["controller_id"],"gate_identity_changed")
def allows_bind(ledger,rid):
    gate=ledger.db.execute("SELECT state FROM gf_serving_replica_gate WHERE replica=?",(rid,)).fetchone()
    return not gate or gate[0]=="active"
def _state(ledger,rid):
    row=ledger.db.execute("SELECT replica,identity_sha256,controller_id,state,revision,fence,updated FROM gf_serving_replica_gate WHERE replica=?",(rid,)).fetchone()
    check(row is not None,"unknown_managed_replica")
    r=dict(row);r["updated"]=float(r["updated"])
    inflight,uncertain=ledger.db.execute("SELECT COUNT(*),COALESCE(SUM(CASE WHEN state='uncertain' THEN 1 ELSE 0 END),0) FROM gf_serving_receipts WHERE replica=? AND state IN ('running','uncertain')",(rid,)).fetchone()
    apply=ledger.db.execute("SELECT action_id,plan_sha256,fence FROM gf_serving_apply_intent WHERE replica=?",(rid,)).fetchone()
    last=ledger.db.execute("SELECT id,plan_sha256 FROM gf_serving_gate_receipts WHERE replica=? AND fence=?",(rid,r["fence"])).fetchone()
    if not last:last=ledger.db.execute("SELECT action_id,plan_sha256 FROM gf_serving_apply_history WHERE replica=? AND fence=?",(rid,r["fence"])).fetchone()
    r.update(inflight=int(inflight),uncertain=int(uncertain),apply_intent=dict(apply) if apply else None,last_action_id=last[0] if last else None,plan_sha256=last[1] if last else None)
    return r
def status(ledger,rid):
    with ledger.tx():return _state(ledger,rid)
def snapshot(ledger):
    with ledger.tx():
        ids=[r[0] for r in ledger.db.execute("SELECT replica FROM gf_serving_replica_gate ORDER BY replica").fetchall()]
        return [_state(ledger,rid) for rid in ids]
def execute(ledger,action,health_verified=False):
    required={"action_id","fence","verb","replica","identity_sha256","plan_sha256","expected_revision","controller_id"}
    check(type(action) is dict and required<=set(action) and set(action)<=required|{"evidence"},"invalid_gate")
    aid=action["action_id"];rid=action["replica"];controller=action["controller_id"]
    fence=action["fence"];rev=action["expected_revision"];verb=action["verb"];identity=action["identity_sha256"];plan=action["plan_sha256"]
    check(all(isid(k) for k in (aid,rid,controller)) and integer(fence,1,2**53-1) and integer(rev,0,2**53-1) and verb in ("deny","activate","stop") and all(ishash(x) for x in (identity,plan)),"invalid_gate")
    raw=canon(action);check(len(raw.encode())<=8192,"gate_evidence_too_large")
    digest=hashlib.sha256(raw.encode()).hexdigest()
    with ledger.tx():
        prev=ledger.db.execute("SELECT digest,receipt FROM gf_serving_gate_receipts WHERE id=?",(aid,)).fetchone()
        if prev:
            check(prev[0]==digest,"gate_receipt_conflict")
            return json.loads(prev[1])
        current=_state(ledger,rid);now=ledger.now()
        check(current["identity_sha256"]==identity and current["controller_id"]==controller,"gate_identity_mismatch")
        check(rev==current["revision"] and fence>current["fence"],"gate_fence_conflict")
        evidence=action.get("evidence")
        check(not current["apply_intent"] and current["state"]!="applying","apply_unreconciled")
        if verb=="deny":state="draining" if current["state"]!="inactive" else "inactive"
        else:
            check(type(evidence) is dict and evidence.get("identity_sha256")==identity and evidence.get("plan_sha256")==plan,"gate_observation_required")
            ts=evidence.get("observed_at")
            check(type(ts) in (int,float) and math.isfinite(ts) and 0<=now-ts<=30,"gate_observation_stale")
            check(current["inflight"]==0 and current["uncertain"]==0,"replica_not_drained")
            if verb=="activate":
                check(current["state"] in ("inactive","draining") and health_verified is True and evidence.get("kubernetes_ready") is True and evidence.get("private_service") is True,"gate_health_unverified")
                state="active"
            else:
                check(current["state"] in ("inactive","draining") and evidence.get("observed_stopped") is True,"gate_stop_unverified")
                state="inactive"
        ledger.db.execute("UPDATE gf_serving_replica_gate SET state=?,revision=?,fence=?,updated=? WHERE replica=?",(state,rev+1,fence,now,rid))
        receipt={"action_id":aid,"fence":fence,"outcome":"confirmed","receipt":{**_state(ledger,rid),"last_action_id":aid,"plan_sha256":plan}}
        ledger.db.execute("INSERT INTO gf_serving_gate_receipts VALUES(?,?,?,?,?,?,?)",(aid,rid,digest,fence,plan,canon(receipt),now))
        ledger.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,now,controller,"replica_"+verb,rid,plan))
        return receipt


def begin_apply(ledger,action):
    """Cross-controller exclusion before external non-transactional K8s mutation.
    Never repeat a begin: the external result could be unknown after a crash.
    """
    rid=action["replica"];aid=action["action_id"];fence=action["fence"];plan=action["plan_sha256"]
    check(isid(rid) and isid(aid) and integer(fence,1,2**53-1) and ishash(plan),"invalid_apply")
    with ledger.tx():
        cur=_state(ledger,rid);now=ledger.now()
        check(cur["controller_id"]==action["controller_id"] and cur["identity_sha256"]==action["identity_sha256"],"gate_identity_mismatch")
        check(cur["revision"]==action["expected_revision"] and fence>cur["fence"] and not cur["apply_intent"],"gate_fence_conflict")
        check(cur["state"] in ("inactive","draining") and cur["inflight"]==0 and cur["uncertain"]==0,"replica_not_drained")
        ledger.db.execute("INSERT INTO gf_serving_apply_intent VALUES(?,?,?,?,?,?)",(rid,aid,cur["state"],plan,fence,now))
        ledger.db.execute("UPDATE gf_serving_replica_gate SET state='applying',revision=?,fence=?,updated=? WHERE replica=?",(cur["revision"]+1,fence,now,rid))
        ledger.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,now,cur["controller_id"],"replica_apply_intent",rid,plan))
        return _state(ledger,rid)

def finish_apply(ledger,action,confirmed=False,reconcile=False):
    # confirmed means API accepted, not necessarily readiness; keep gate closed.
    # For uncertain external outcomes an operator must verify actual state before
    # separately reconciling; without that leave the intent indefinitely fenced.
    check(confirmed is True,"external_apply_uncertain")
    rid=action["replica"];aid=action["action_id"]
    with ledger.tx():
        cur=_state(ledger,rid);x=ledger.db.execute("SELECT action_id,prior_state,plan_sha256,fence FROM gf_serving_apply_intent WHERE replica=?",(rid,)).fetchone()
        check(cur["state"]=="applying" and x and x[0]==aid and x[2]==action["plan_sha256"] and x[3]==action["fence"] and cur["inflight"]==0 and cur["uncertain"]==0,"apply_intent_mismatch")
        check(cur["controller_id"]==action["controller_id"] and cur["identity_sha256"]==action["identity_sha256"],"gate_identity_mismatch")
        now=ledger.now();ledger.db.execute("DELETE FROM gf_serving_apply_intent WHERE replica=?",(rid,))
        ledger.db.execute("UPDATE gf_serving_replica_gate SET state=?,revision=?,updated=? WHERE replica=?",(x[1],cur["revision"]+1,now,rid))
        ledger.db.execute("INSERT INTO gf_serving_apply_history VALUES(?,?,?,?,?)",(aid,rid,x[2],x[3],now))
        ledger.db.execute("INSERT INTO gf_serving_audit VALUES(?,?,?,?,?,?)",(uuid.uuid4().hex,now,cur["controller_id"],"replica_apply_reconciled" if reconcile else "replica_apply_accepted",rid,x[2]))
        return _state(ledger,rid)

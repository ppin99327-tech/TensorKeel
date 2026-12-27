"""Bounded tenant-scoped request locality hints; never store prompts or KV tensors.

Only a successful, authoritative serving receipt creates a hint. The hint is
advisory, not proof of an engine cache hit, a reservation, or a migration.
"""
import hashlib
import hmac
import json
import os
import re

DDL = """
CREATE TABLE IF NOT EXISTS gf_serving_locality_epoch(replica TEXT PRIMARY KEY, generation INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS gf_serving_locality_hint(k TEXT PRIMARY KEY, tenant TEXT NOT NULL, replica TEXT NOT NULL, generation INTEGER NOT NULL, gate_revision INTEGER NOT NULL, touched REAL NOT NULL);
CREATE INDEX IF NOT EXISTS gf_serving_locality_tenant ON gf_serving_locality_hint(tenant,touched);
CREATE INDEX IF NOT EXISTS gf_serving_locality_replica ON gf_serving_locality_hint(replica);
CREATE INDEX IF NOT EXISTS gf_serving_locality_expiry ON gf_serving_locality_hint(touched);
"""
def validate(raw, replicas):
    if raw is None:
        return None
    required={"secret_env","ttl_seconds","max_entries","max_tenant_entries","prefix_bytes"}
    if type(raw) is not dict or not required<=set(raw)<=required|{"warmup_replicas"}:
        raise ValueError("invalid request locality policy")
    env=raw["secret_env"]
    if type(env) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]{2,63}",env):
        raise ValueError("invalid request locality secret reference")
    for k,lo,hi in (("ttl_seconds",15,600),("max_entries",1,16384),("max_tenant_entries",1,1024),("prefix_bytes",32,2048)):
        if type(raw[k]) is not int or not lo<=raw[k]<=hi:
            raise ValueError("invalid request locality bounds")
    if raw["max_tenant_entries"]>raw["max_entries"]:
        raise ValueError("tenant locality limit exceeds global limit")
    warm=raw.get("warmup_replicas",{})
    if type(warm) is not dict or len(warm)>128 or any(type(r) is not str or r not in replicas or type(digests) is not list or not 1<=len(digests)<=16 or any(type(x) is not str or not re.fullmatch(r"[0-9a-f]{64}",x) for x in digests) or len(set(digests))!=len(digests) for r,digests in warm.items()):
        raise ValueError("invalid warmup replica allowlist")
    if any(not replicas[r].get("tenant") or replicas[r].get("engine") not in ("vllm","sglang","llama_cpp") or not set(replicas[r]["capabilities"])&{"chat","completion"} for r in warm):
        raise ValueError("warmup requires an explicitly tenant-dedicated supported engine")
    return raw

class Locality:
    def __init__(self,policy,replicas,env=None):
        self.policy=validate(policy,replicas)
        value=(os.environ if env is None else env).get(policy["secret_env"])
        if type(value) is not str or not re.fullmatch(r"[0-9a-fA-F]{64}",value):
            raise ValueError("request locality requires a 256-bit hex secret")
        self._key=bytes.fromhex(value)
        self.replicas=replicas

    def key(self,tenant,req):
        op=req.get("operation")
        if op not in ("chat","completion"):
            return None
        inp=req.get("input")
        if op=="chat":
            if type(inp) is not list or not inp or any(type(m) is not dict or type(m.get("content")) is not str for m in inp):
                return None
            # Support a stable leading system/user message. Do not concatenate
            # roles with delimiters that could collide with message content.
            role=inp[0].get("role")
            text=inp[0]["content"]
        else:
            role=None;text=inp
        if type(text) is not str:
            return None
        raw=text.encode("utf-8")[:self.policy["prefix_bytes"]]
        if len(raw)<32:
            return None
        scope=json.dumps(["gf-locality-v1",tenant,req["model"],op,role],ensure_ascii=False,separators=(",",":")).encode()
        return hmac.new(self._key,scope+b"\0"+raw,hashlib.sha256).hexdigest()

    @staticmethod
    def epoch(ledger,replica):
        r=ledger.db.execute("SELECT generation FROM gf_serving_locality_epoch WHERE replica=?",(replica,)).fetchone()
        g=ledger.db.execute("SELECT state,revision FROM gf_serving_replica_gate WHERE replica=?",(replica,)).fetchone()
        return (int(r[0]) if r else 0,int(g[1]) if g else -1) if not g or g[0]=="active" else None

    def trim(self,ledger,tenant,now):
        ledger.db.execute("DELETE FROM gf_serving_locality_hint WHERE touched<? OR touched>?",(now-self.policy["ttl_seconds"],now))
        # The ledger transaction's advisory lock serializes these bounds
        # across all Hub writers.
        for where,args,cap in (("WHERE tenant=?",(tenant,),self.policy["max_tenant_entries"]),("",(),self.policy["max_entries"])):
            count=ledger.db.execute("SELECT COUNT(*) FROM gf_serving_locality_hint "+where,args).fetchone()[0]
            if count>cap:
                ledger.db.execute("DELETE FROM gf_serving_locality_hint WHERE k IN (SELECT k FROM gf_serving_locality_hint "+where+" ORDER BY touched ASC,k ASC LIMIT ?)",args+(count-cap,))

    def preferred(self,ledger,tenant,key):
        if key is None:
            return None
        with ledger.tx():
            row=ledger.db.execute("SELECT replica,generation,gate_revision,touched FROM gf_serving_locality_hint WHERE k=? AND tenant=?",(key,tenant)).fetchone()
            if not row:
                return None
            now=ledger.now()
            epoch=self.epoch(ledger,row[0])
            if epoch!=(row[1],row[2]) or not 0<=now-row[3]<=self.policy["ttl_seconds"]:
                ledger.db.execute("DELETE FROM gf_serving_locality_hint WHERE k=?",(key,))
                return None
            return row[0]

    def remember(self,ledger,tenant,key,replica,epoch,now):
        # Called strictly inside the authoritative successful settlement tx.
        if key is None or epoch is None or epoch!=self.epoch(ledger,replica):
            return
        ledger.db.execute("INSERT INTO gf_serving_locality_hint VALUES(?,?,?,?,?,?) ON CONFLICT(k) DO UPDATE SET replica=excluded.replica,generation=excluded.generation,gate_revision=excluded.gate_revision,touched=excluded.touched",(key,tenant,replica,*epoch,now))
        self.trim(ledger,tenant,now)

    def invalidate(self,ledger,replica):
        # Call inside tx before/at the cold transition; never changes gate or
        # outstanding work, and does not evict actual engine cache.
        if replica not in self.replicas:
            raise ValueError("unknown locality replica")
        ledger.db.execute("INSERT INTO gf_serving_locality_epoch VALUES(?,1) ON CONFLICT(replica) DO UPDATE SET generation=gf_serving_locality_epoch.generation+1",(replica,))
        ledger.db.execute("DELETE FROM gf_serving_locality_hint WHERE replica=?",(replica,))
        return ledger.db.execute("SELECT generation FROM gf_serving_locality_epoch WHERE replica=?",(replica,)).fetchone()[0]

    def snapshot(self,ledger):
        with ledger.tx():
            now=ledger.now()
            count=ledger.db.execute("SELECT COUNT(*) FROM gf_serving_locality_hint h LEFT JOIN gf_serving_locality_epoch e ON h.replica=e.replica LEFT JOIN gf_serving_replica_gate g ON h.replica=g.replica WHERE h.touched>=? AND h.touched<=? AND h.generation=COALESCE(e.generation,0) AND h.gate_revision=COALESCE(g.revision,-1) AND (g.state IS NULL OR g.state='active')",(now-self.policy["ttl_seconds"],now)).fetchone()[0]
            # No digests, tenant names, prompt identity or routing history.
            return {"enabled":True,"recent_hint_count":int(count),"max_entries":self.policy["max_entries"],"ttl_seconds":self.policy["ttl_seconds"],"scope":"advisory locality only; not engine cache hit or KV storage"}


def main(argv=None):
    import argparse
    import sys
    from serving_plane import ServingPlane
    parser=argparse.ArgumentParser(description="Reviewed request locality operations; no engine cache migration")
    parser.add_argument("--config",required=True,help="trusted local controller config")
    sub=parser.add_subparsers(dest="verb",required=True)
    sub.add_parser("status")
    cold=sub.add_parser("cold");cold.add_argument("replica");cold.add_argument("--execute",action="store_true")
    warm=sub.add_parser("warm");warm.add_argument("replica");warm.add_argument("operation",choices=("chat","completion"));warm.add_argument("--operation-id",required=True);warm.add_argument("--execute",action="store_true")
    args=parser.parse_args(argv)
    plane=None
    try:
        if args.verb!="status" and not args.execute:
            raise ValueError("explicit execution required")
        with open(args.config,"rb") as f:cfg=json.loads(f.read(2*1024*1024+1))
        if type(cfg) is not dict or cfg.get("schema")!="gf-serving-locality-config-v1" or set(cfg)!={"schema","serving_plane","tenant_ids","pg_dsn_env"} or not isinstance(cfg["pg_dsn_env"],str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{2,63}",cfg["pg_dsn_env"]):
            raise ValueError("invalid trusted locality config")
        dsn=os.environ.get(cfg["pg_dsn_env"])
        if not dsn:
            raise ValueError("production PostgreSQL credential required")
        plane=ServingPlane(cfg["serving_plane"],cfg["tenant_ids"],pg_dsn=dsn)
        if not plane.locality:
            raise ValueError("request locality disabled")
        if args.verb=="status":result=plane.locality.snapshot(plane.ledger)
        elif args.verb=="cold":result=plane.cold_locality(args.replica)
        else:
            # Exact bytes: intentionally no strip, print, argv or file path.
            prefix=sys.stdin.buffer.read(2049)
            if len(prefix)>2048:raise ValueError("warmup prefix too large")
            result=plane.warm_locality(args.replica,args.operation,prefix.decode("utf-8"),args.operation_id)
        print(json.dumps(result,sort_keys=True))
        return 0
    except Exception:
        print("Locality operation unavailable; inspect operator configuration and serving receipts before retry.",file=sys.stderr)
        return 1
    finally:
        if plane is not None:plane.close()

if __name__=="__main__":
    raise SystemExit(main())

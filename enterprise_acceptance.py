"""Disposable loopback HTTP enterprise rehearsal (CPU math, synthetic GPU telemetry).

Actual local Hub processes, SQLite ledger and POSIX result store; no hardware faults.
"""
import argparse
import hashlib
import json
import multiprocessing
import secrets
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from pathlib import Path

from broker import CPUBackend
from gateway import create_server
from hub import Hub, Policy, WorkerPolicy
from storage import PosixStore

SCALES = (1, 2, 8, 16, 32, 64, 128)
FIXTURES = (("A100", 40960), ("H100", 81920), ("L40S", 49152), ("L4", 24576))
P = {"op": "matmul", "a": [[2]], "b": [[3]]}


def need(condition, message):
    if not condition:
        raise RuntimeError(message)


def inventory(n):
    if n not in SCALES:
        raise ValueError("unsupported rehearsal scale")
    slots = {}
    for i in range(n):
        key = f"w{i:03}"
        uid = f"GPU-{uuid.UUID(int=i+1)}"
        model, memory = FIXTURES[i % len(FIXTURES)]
        slots[key] = (WorkerPolicy(f"node{i//2}", uid, "matmul", 1000000, 1,
                                  backend="cuda", rack=f"rack{i//8}", power_domain=f"feed{i//4}"),
                      dict(uuid=uid, model=f"{model} fixture", driver="simulated",
                           mig="Disabled", total_mib=memory, free_mib=memory-1024,
                           temperature_c=55, util_pct=5))
    return slots


def _serve(ready, db, objects, policies, workers, observers, principals):
    hub = None
    server = None
    try:
        hub = Hub(db, policies, workers, shared_sqlite_test=True, retry_pure_matmul=1,
                  timeout=120, observers=observers, blob_store=PosixStore(objects, identity="acceptance"))
        server = create_server(hub, principals, "127.0.0.1", 0)
        ready.send(("ready", server.server_port))
        server.serve_forever()
    except BaseException as exc:
        ready.send(("error", repr(exc)))
        raise
    finally:
        ready.close()
        if server:
            server.server_close()
        if hub:
            hub.close()


class Process:
    def __init__(self, args):
        ctx = multiprocessing.get_context("spawn")
        parent, child = ctx.Pipe(duplex=False)
        self.process = ctx.Process(target=_serve, args=(child, *args), daemon=True)
        self.process.start()
        child.close()
        try:
            if not parent.poll(15):
                raise RuntimeError("local Hub startup timed out")
            state, value = parent.recv()
            if state != "ready":
                raise RuntimeError(value)
            self.url = f"http://127.0.0.1:{value}"
        except BaseException:
            self.close()
            raise
        finally:
            parent.close()

    def close(self):
        if self.process.is_alive():
            self.process.terminate()
            self.process.join(5)
            if self.process.is_alive():
                self.process.kill()
        self.process.join(5)


def request(proc, token, path, body=None, expected=200, idem=None):
    headers = {"Authorization": f"Bearer {token}"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if idem is not None:
        headers["Idempotency-Key"] = idem
    req = urllib.request.Request(proc.url + path,
                                 json.dumps(body).encode() if body is not None else None,
                                 headers=headers)
    try:
        # Never relay fixture credentials to environmental proxies.
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req, timeout=10) as response:
            code, data = response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        code, data = exc.code, json.load(exc)
    need(code == expected, f"{path}: expected {expected}, got {code}: {data}")
    return data


def run(n):
    start = time.monotonic()
    slots = inventory(n)
    workers = {k: p for k, (p, _) in slots.items()}
    observers = {"observer": {kind: sorted({getattr(p, kind) for p in workers.values()})
                              for kind in ("node", "rack", "power_domain")}}
    observers["observer"]["gpu"] = [p.physical_id for p in workers.values()]
    policies = {t: Policy(1, 512, 10**9, 1000000, ("matmul",), max_running=512)
                for t in ("tenant-a", "tenant-b")}
    roles = {"admin": ("admin", "admin"), "observer": ("hardware_observer", "observer"),
             **{t: ("tenant", t) for t in policies}, **{k: ("worker", k) for k in workers}}
    tokens = {k: secrets.token_hex(32) for k in roles}
    principals = {hashlib.sha256(tokens[k].encode()).digest(): role for k, role in roles.items()}
    sessions = {k: str(uuid.uuid4()) for k in workers}
    procs = []
    with tempfile.TemporaryDirectory(prefix="gf-accept-") as d:
        args = (str(Path(d)/"ledger.sqlite"), str(Path(d)/"objects"), policies,
                workers, observers, principals)
        try:
            procs.append(Process(args))
            procs.append(Process(args))
            a, b = procs
            def call(proc, actor, path, body=None, **kw):
                return request(proc, tokens[actor], path, body, **kw)
            def worker(proc, key, path, body, **kw):
                return call(proc, key, "/worker/"+path, {"session": sessions[key], **body}, **kw)
            def register(proc, key):
                p, telemetry = slots[key]
                result = worker(proc, key, "register", {"physical_id": p.physical_id, "telemetry": telemetry})
                need(result["state"] == "ready", "registration did not yield ready")
            def finish(proc, key, batch, *, expected=200):
                outputs = CPUBackend().batch([j["payload"] for j in batch["jobs"]])
                return worker(proc, key, "finish", {"lease": batch["lease"], "outcomes": [
                    {"id": j["id"], "status": "succeeded", "result": r}
                    for j, r in zip(batch["jobs"], outputs)], "elapsed": 0}, expected=expected)
            for i, key in enumerate(workers):
                register(procs[i%2], key)
            initial = {}
            for i in range(n):
                t = "tenant-a" if i%2 == 0 else "tenant-b"
                body = {"profile": "matmul", "payload": P}
                job = call(a, t, "/v1/jobs", body, idem=f"submit-{i}", expected=202)["id"]
                need(call(b, t, "/v1/jobs", body, idem=f"submit-{i}", expected=202)["id"] == job,
                     "cross-process submission replay produced a different job")
                initial[job] = t
            leases = {k: worker(b, k, "claim", {"poll_id": "initial", "wait_seconds": 0}) for k in workers}
            need({j["id"] for x in leases.values() for j in x["jobs"]} == set(initial),
                 "initial assignment mismatch")
            need(len({x["lease"] for x in leases.values()}) == n, "lease collision")
            first = next(iter(workers))
            fault_specs = [("node", workers[first].node, "host_memory_uncorrectable"),
                           ("gpu", workers[first].physical_id, "gpu_ecc_uncorrectable")]
            if n >= 8:
                fault_specs += [("power_domain", "feed1", "psu_redundancy_lost"),
                                ("power_domain", "feed1", "power_lost")]
            if n >= 16:
                fault_specs += [("node", "node4", "node_unreachable"),
                                ("gpu", workers["w010"].physical_id, "gpu_ecc_uncorrectable")]
            failed = set()
            receipts = []
            for index, (scope, target, code) in enumerate(fault_specs):
                body = dict(event_id=f"fixture-{index}", scope=scope, target=target,
                            code=code, detail="synthetic operator event; no physical fault")
                call(a, "tenant-a", "/hardware/event", body, expected=403)
                r = call(a, "observer", "/hardware/event", body)
                need(call(b, "observer", "/hardware/event", body)["duplicate"], "fault replay not deduplicated")
                match = {k for k,p in workers.items() if (p.physical_id if scope=="gpu" else getattr(p,scope))==target}
                need(r["affected_slots"] == len(match), "fault affected slot mismatch")
                if r["severity"] == "critical":
                    failed.update(match)
                else:
                    for key in match - failed:
                        for job in leases[key]["jobs"]:
                            need(call(b, initial[job["id"]], "/v1/jobs/"+job["id"])["status"]=="running",
                                 "warning unexpectedly fenced an active job")
                receipts.append(r["id"])
            # Terminate one disposable local Hub process, retaining durable shared state.
            a.close()
            summary = call(b, "admin", "/admin/summary")
            need({w["id"] for w in summary["workers"] if w["state"]=="quarantined"} == failed,
                 "quarantine union incorrect after process termination")
            for key in failed:
                finish(b, key, leases[key], expected=400)
            for key in set(workers)-failed:
                need(finish(b, key, leases[key])["accepted"], "healthy work failed")
                need(finish(b, key, leases[key])["duplicate"], "completion duplicate not recognized")
            # Demonstrate degraded service before incident clear where capacity survives.
            replays = set()
            healthy = sorted(set(workers)-failed)
            if healthy:
                for index in range(len(failed)):
                    key = healthy[index % len(healthy)]
                    batch = worker(b, key, "claim", {"poll_id": f"degraded-{index}", "wait_seconds": 0})
                    need(len(batch["jobs"])==1, "missing degraded-service retry job")
                    replays.update(j["id"] for j in batch["jobs"])
                    need(finish(b, key, batch)["accepted"], "degraded service retry failed")
            degraded_retries = len(replays)
            # Reject premature recovery while an incident is open; reject old sessions after clear.
            call(b, "admin", "/admin/recover-worker", {"worker": first, "reason": "fixture",
                 "old_process_stopped": True}, expected=400)
            for fid in receipts:
                call(b, "observer", "/admin/fault-clear", {"id": fid, "reason": "fixture", "verified": True}, expected=403)
                call(b, "admin", "/admin/fault-clear", {"id": fid, "reason": "fixture repaired", "verified": True})
            for key in sorted(failed):
                r = call(b, "admin", "/admin/recover-worker", {"worker": key, "reason": "fixture fenced",
                         "old_process_stopped": True})
                need(r["fresh_registration_required"], "missing fresh-registration requirement")
                worker(b, key, "claim", {"poll_id": "old", "wait_seconds": 0}, expected=400)
                sessions[key] = str(uuid.uuid4())
                register(b, key)
            for key in sorted(failed) if not healthy else []:
                batch = worker(b, key, "claim", {"poll_id": "replay", "wait_seconds": 0})
                need(len(batch["jobs"])==1, "missing retry job")
                replays.update(j["id"] for j in batch["jobs"])
                need(finish(b, key, batch)["accepted"], "retry completion failed")
            need(replays == {j["id"] for key in failed for j in leases[key]["jobs"]},
                 "unexpected deterministic job retry")
            for jid, owner in initial.items():
                need(call(b, owner, "/v1/jobs/"+jid)["result"] == [[6]], "incorrect stored CPU result")
                other = "tenant-b" if owner=="tenant-a" else "tenant-a"
                call(b, other, "/v1/jobs/"+jid, expected=404)
            summary = call(b, "admin", "/admin/summary")
            need(all(w["state"]=="ready" for w in summary["workers"]), "incomplete worker recovery")
            # Restart lost gateway and verify persisted result and replay receipts on fresh process.
            c = Process(args)
            procs.append(c)
            for jid, owner in initial.items():
                need(call(c, owner, "/v1/jobs/"+jid)["result"]==[[6]], "result not durable across process restart")
            need(any(p.is_file() for p in (Path(d)/"objects").rglob("*")), "no POSIX result objects")
            return {"slots": n, "synthetic_models": dict(Counter(t["model"] for _,t in slots.values())),
                    "unique_initial_leases": n, "logical_incidents": len(receipts),
                    "quarantined_union": len(failed), "stale_receipts_rejected": len(failed),
                    "deterministic_retries": len(replays), "degraded_retries": degraded_retries, "fresh_sessions": len(failed),
                    "cpu_results": n, "cross_tenant_denials": n, "restarted_gateway_results": n,
                    "local_elapsed_s": round(time.monotonic()-start, 3), "passed": True}
        finally:
            for p in reversed(procs):
                p.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scales", type=int, nargs="+", default=list(SCALES), choices=SCALES)
    args=parser.parse_args()
    if len(args.scales)!=len(set(args.scales)):
        parser.error("duplicate scale")
    print(json.dumps({"scope":"local disposable Hub processes; HTTP/SQLite/POSIX/CPU reference math; GPUs and fault events synthetic; no physical hardware, GPU Worker process, PG or Kubernetes validation",
                      "scenarios":[run(n) for n in args.scales]},indent=2))


if __name__=="__main__":
    main()

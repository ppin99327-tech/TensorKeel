"""Bounded, opt-in model staging control for one dedicated administrative Hub.
No shell, model loading, download, tenant model upload or automatic rollout.
Actual staging/publishing is shared with the model CLI.
"""
from __future__ import annotations
import copy
import threading
import time
import uuid
from broker import BrokerError

class ModelAdmin:
    def __init__(self, store, audit=None, repository_root=None, cache_root=None):
        self.store=store
        self.repository_root=repository_root;self.cache_root=cache_root
        if bool(repository_root)!=bool(cache_root):raise ValueError("both repository and node cache roots required")
        if repository_root:
            from pathlib import Path
            from model_distribution import ArtifactRepository
            roots=[Path(repository_root),Path(cache_root),Path(store.root),Path(store.staging)]
            if any(a.is_relative_to(b) or b.is_relative_to(a) for i,a in enumerate(roots) for b in roots[i+1:]):raise ValueError("separate configured model roots required")
            ArtifactRepository(repository_root);ArtifactRepository(cache_root)
        self.audit=audit or (lambda *_:None)
        self.lock=threading.Lock()
        self.job=None
        self.thread=None
        self.closing=False

    def status(self):
        with self.lock:
            return {"enabled":True,"job":copy.deepcopy(self.job),"scope":"local staging/distribution only; not deployed","distribution_enabled":bool(self.repository_root)}

    def submit(self, action, spec, actor):
        if action not in ("plan","install","list","verify","publish","fetch","repository_catalog","cache_catalog") or type(spec) is not dict:
            raise BrokerError("invalid model operation")
        with self.lock:
            if self.closing or (self.thread is not None and self.thread.is_alive()):
                raise BrokerError("model staging busy; wait for the current task")
            job_id=uuid.uuid4().hex
            # Durable audit of intent before any write. Never record credentials,
            # arbitrary user-supplied paths or model content in the ledger.
            self.audit(job_id,"model_"+action+"_requested",actor)
            self.job={"id":job_id,"action":action,"status":"running","started":time.time()}
            clean=copy.deepcopy(spec)
            self.thread=threading.Thread(target=self._run,args=(job_id,action,clean,actor),daemon=True)
            self.thread.start()
            return {"id":job_id,"status":"running"}

    def _run(self,job_id,action,spec,actor):
        result=None
        outcome="failed"
        try:
            result=self._execute(action,spec)
            outcome="succeeded"
        except (ValueError,KeyError,TypeError,OSError,RuntimeError,BrokerError):
            # Requester's inputs or local exception text may contain secrets/paths.
            # The CLI remains available for detailed operator diagnostics.
            result={"error":"model operation failed; verify reviewed staged files and CLI diagnostics"}
        except Exception:
            result={"error":"model operation failed; check local operator diagnostics"}
        try:
            self.audit(job_id,"model_"+action+"_"+outcome,actor)
        except Exception:
            # Publication might already be durable. Never report it as safely
            # rolled back; the operator must inventory/reconcile via CLI.
            outcome="reconcile"
            result={"error":"audit completion unavailable; reconcile local catalog before retrying"}
        with self.lock:
            self.job.update(status=outcome,finished=time.time(),result=result)

    def _execute(self,action,spec):
        if action in ("publish","fetch","repository_catalog","cache_catalog"):
            if not self.repository_root:raise ValueError("model distribution disabled")
            from model_distribution import ArtifactRepository,transfer
            if action in ("repository_catalog","cache_catalog"):
                if spec:raise ValueError("catalog requires empty input")
                return {"catalog":ArtifactRepository(self.repository_root if action=="repository_catalog" else self.cache_root).catalog()}
            if set(spec)!={"artifact_id"}:raise ValueError("distribution requires artifact ID")
            source,destination=(self.store.root,self.repository_root) if action=="publish" else (self.repository_root,self.cache_root)
            return transfer(source,destination,spec["artifact_id"])
        if action=="plan":
            return self.store.plan(spec)
        if action=="install":
            if set(spec)!={"spec","expected_plan_sha256"}:
                raise ValueError("install requires reviewed plan")
            return self.store.install(spec["spec"],spec["expected_plan_sha256"])
        if action=="list":
            if spec:raise ValueError("list requires empty input")
            return {"staged":self.store.list_staged(),"installed":self.store.list_models()}
        if set(spec)!={"artifact_id"}:
            raise ValueError("verify requires artifact ID")
        return self.store.verify_model(spec["artifact_id"])

    def stop(self, timeout=0):
        with self.lock:self.closing=True;t=self.thread
        if t:t.join(max(0,timeout))
        return t is None or not t.is_alive()

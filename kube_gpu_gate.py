"""Whole-card Kubernetes qualification gate.

No deployments, cluster changes, fault injection or cloud provisioning. Live
collection requires an explicit disposable-cluster attestation. A supplied
snapshot is always an offline consistency check, never live GPU evidence.
"""
import argparse
import collections
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path

from gpu_acceptance import HTTP, accept, inventory_gate
from telemetry import FIELDS, parse as parse_gpu

GPU = "nvidia.com/gpu"
MIG_OFF = {"disabled", "n/a", "[n/a]", "not supported", "[not supported]"}
DNS = re.compile(r"(?=.{1,253}$)[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?")
DIGEST = re.compile(r"[^\s@]+@sha256:[0-9a-f]{64}")
UUID = re.compile(r"gpu-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
PLUGIN_ARGS = {
    "--mig-strategy=none", "--fail-on-init-error=true",
    "--device-id-strategy=uuid", "--device-list-strategy=envvar",
}
PLUGIN_ENV = {
    "MIG_STRATEGY": "none", "FAIL_ON_INIT_ERROR": "true",
    "DEVICE_ID_STRATEGY": "uuid", "DEVICE_LIST_STRATEGY": "envvar",
    "NVIDIA_VISIBLE_DEVICES": "all", "NVIDIA_DRIVER_CAPABILITIES": "compute,utility",
}


class GateError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise GateError(message)


def name(value):
    require(isinstance(value, str) and DNS.fullmatch(value), "invalid Kubernetes identifier")
    return value


def uid(value):
    require(isinstance(value, str) and 1 <= len(value) <= 128, "object UID missing")
    return value


def image(value):
    require(isinstance(value, str) and DIGEST.fullmatch(value), "image must use reviewed immutable repository@sha256 digest")
    return value


def card(value):
    require(isinstance(value, str) and UUID.fullmatch(value), "physical GPU UUID required")
    return value.lower()


def count(value):
    # Kubernetes extended resources are nonnegative integer quantities; reject
    # booleans, fractional notation, exponents and milli-GPU values.
    require(type(value) is int or (type(value) is str and re.fullmatch(r"0|[1-9][0-9]*", value)), "noninteger GPU resource quantity")
    n = int(value)
    require(0 <= n <= 128, "GPU quantity out of supported qualification range")
    return n


def nvidia_keys(mapping):
    return {k for k in mapping if k.startswith("nvidia.com/")}


def gpu_requested(container):
    resources = container.get("resources", {})
    req, lim = resources.get("requests", {}), resources.get("limits", {})
    require(not (nvidia_keys(req) | nvidia_keys(lim)) - {GPU}, "MIG/shared/other NVIDIA resource requested")
    a, b = count(req.get(GPU, lim.get(GPU, 0))), count(lim.get(GPU, 0))
    require(a == b, "GPU request and limit differ")
    return a


def by_name(items, key, label):
    result = {}
    for item in items:
        k = key(item)
        require(k not in result, f"duplicate {label}")
        result[k] = item
    return result


def normalize_plan(plan):
    require(isinstance(plan, dict), "plan object required")
    require(set(plan) == {"namespace", "plugin", "workers"}, "plan fields must be namespace, plugin, workers")
    ns = name(plan["namespace"])
    p = plan["plugin"]
    require(set(p) == {"namespace", "daemonset", "container", "image"}, "plugin plan requires namespace, daemonset, container, image")
    plugin = {k: name(p[k]) for k in ("namespace", "daemonset", "container")}
    plugin["image"] = image(p["image"])
    workers = []
    for w in plan["workers"]:
        require(set(w) == {"id", "pod", "container", "node", "uuid", "image"}, "worker plan has unexpected/missing fields")
        normalized = {k: name(w[k]) for k in ("id", "pod", "container", "node")}
        normalized.update(uuid=card(w["uuid"]), image=image(w["image"]))
        workers.append(normalized)
    require(1 <= len(workers) <= 128, "qualification supports 1..128 cards")
    for k in ("id", "pod", "uuid"):
        require(len({w[k] for w in workers}) == len(workers), f"duplicate worker {k}")
    return ns, plugin, sorted(workers, key=lambda w: w["id"])


def ready(obj):
    return any(c.get("type") == "Ready" and c.get("status") == "True" for c in obj.get("status", {}).get("conditions", []))


def running_container(pod, container, approved):
    meta, spec, status = pod["metadata"], pod["spec"], pod["status"]
    require(not meta.get("deletionTimestamp") and status.get("phase") == "Running" and ready(pod), "Pod not stable Running/Ready")
    c = by_name(spec.get("containers", []), lambda x: x["name"], "container").get(container)
    s = by_name(status.get("containerStatuses", []), lambda x: x["name"], "container status").get(container)
    require(c is not None and s is not None and s.get("ready") is True and "running" in s.get("state", {}), "container not Running/Ready")
    require(c.get("image") == approved, "Pod image differs from approved immutable reference")
    # Strict by design: some CRI surfaces report a config digest instead of
    # a pullable manifest digest. Reject ambiguity rather than equate them.
    actual = s.get("imageID", "")
    for prefix in ("docker-pullable://", "docker://", "containerd://", "cri-o://"):
        if actual.startswith(prefix):
            actual = actual[len(prefix):]
            break
    require(actual == approved, "runtime imageID does not exactly match approved manifest reference")
    cid = s.get("containerID")
    require(isinstance(cid, str) and bool(cid) and type(s.get("restartCount")) is int and s["restartCount"] >= 0, "container identity/restart count missing")
    return c, (uid(meta.get("uid")), cid, s["restartCount"], actual)


def plain_plugin(container, spec):
    # Only deliberately narrow static whole-card deployment accepted. No
    # opaque config, config manager, envFrom, runtime substitution or sharing.
    require(container.get("command", []) in ([], ["nvidia-device-plugin"]), "unsupported device-plugin entrypoint")
    args = container.get("args", [])
    require(isinstance(args, list) and len(args) == len(set(args)) and all(a in PLUGIN_ARGS for a in args), "unreviewed device-plugin arguments")
    require(not container.get("envFrom"), "opaque device-plugin envFrom")
    env = by_name(container.get("env", []), lambda x: x["name"], "plugin environment")
    for k, v in env.items():
        require(k in PLUGIN_ENV and set(v) == {"name", "value"} and v["value"] == PLUGIN_ENV[k], "unsupported device-plugin environment")
    for flag, var in (("--mig-strategy=none", "MIG_STRATEGY"), ("--device-id-strategy=uuid", "DEVICE_ID_STRATEGY"), ("--fail-on-init-error=true", "FAIL_ON_INIT_ERROR")):
        require(flag in args or var in env, "explicit whole-card device-plugin configuration required")
    require(len(spec.get("containers", [])) == 1 and not spec.get("initContainers") and not spec.get("ephemeralContainers"), "dynamic device-plugin configuration not supported by this gate")
    require(not any("configMap" in v or "projected" in v or "secret" in v for v in spec.get("volumes", [])), "device-plugin config/secret mounts require separate effective-config audit")


def validate_topology(plan, inventory, snapshot):
    """Validate live-shape Kubernetes data without executing commands."""
    ns, plugin, workers = normalize_plan(plan)
    require(not inventory.get("simulation_only"), "synthetic inventory not eligible")
    hosts = by_name(inventory["nodes"], lambda n: name(n["node"]), "inventory node")
    expected = collections.Counter(w["node"] for w in workers)
    actual_cards = {}
    require(set(hosts) == set(expected), "inventory nodes differ from qualification nodes")
    for n, host in hosts.items():
        for g in host["observed"]:
            u = card(g["uuid"])
            require(u not in actual_cards and str(g["mig"]).lower() in MIG_OFF, "duplicate physical GPU or MIG enabled")
            require(type(g["total_mib"]) is int and g["total_mib"] > 0 and isinstance(g["model"], str) and g["model"].startswith("NVIDIA "), "invalid host model/VRAM")
            actual_cards[u] = (n, g["model"], g["total_mib"])
        require(len(host["observed"]) == expected[n], "all approved devices on the selected node must be covered")
    require(set(actual_cards) == {w["uuid"] for w in workers}, "worker and approved host UUID sets differ")
    require(all(actual_cards[w["uuid"]][0] == w["node"] for w in workers), "worker planned on wrong GPU host")

    nodes = by_name(snapshot["nodes"]["items"], lambda n: n["metadata"]["name"], "Node")
    identity = {"nodes": {}, "workers": {}, "plugin": {}}
    for n, target in expected.items():
        obj = nodes.get(n)
        require(obj is not None and ready(obj) and not obj["spec"].get("unschedulable"), "Node unavailable or not Ready")
        status = obj["status"]
        for k in ("capacity", "allocatable"):
            resources = status[k]
            require(nvidia_keys(resources) == {GPU} and count(resources[GPU]) == target, "Node GPU capacity/allocatable does not equal independently approved whole cards")
        labels = obj["metadata"].get("labels", {})
        require("nvidia.com/device-plugin.config" not in labels, "node-specific dynamic plugin config not supported")
        require(labels.get("nvidia.com/gpu.replicas", "1") == "1" and labels.get("nvidia.com/mig.strategy", "none") == "none" and "shared" not in labels.get("nvidia.com/gpu.product", "").lower(), "Node advertises sharing or MIG")
        identity["nodes"][n] = uid(obj["metadata"].get("uid"))

    ds = snapshot["plugin"]
    dm, dsstatus = ds["metadata"], ds["status"]
    require(dm["namespace"] == plugin["namespace"] and dm["name"] == plugin["daemonset"] and not dm.get("deletionTimestamp"), "wrong device-plugin DaemonSet")
    require(dsstatus.get("observedGeneration") == dm.get("generation") and type(dm.get("generation")) is int, "device-plugin DaemonSet reconciliation stale")
    require(dsstatus.get("numberReady") == dsstatus.get("desiredNumberScheduled") and dsstatus.get("updatedNumberScheduled") == dsstatus.get("desiredNumberScheduled") and type(dsstatus.get("numberReady")) is int and dsstatus["numberReady"] >= len(expected), "device-plugin DaemonSet not fully ready/updated")
    dsuid = uid(dm.get("uid"))
    identity["daemonset"] = (dsuid, dm["generation"])
    template = ds["spec"]["template"]["spec"]
    templ_c = by_name(template.get("containers", []), lambda c: c["name"], "plugin template container").get(plugin["container"])
    require(templ_c is not None and templ_c.get("image") == plugin["image"], "device-plugin template image mismatch")
    plain_plugin(templ_c, template)

    pods = by_name(snapshot["pods"]["items"], lambda p: (p["metadata"]["namespace"], p["metadata"]["name"]), "Pod")
    all_worker_keys = {(ns, w["pod"]): w for w in workers}
    plugin_keys = set()
    for key, pod in pods.items():
        n = pod["spec"].get("nodeName")
        if n not in expected or pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
            continue
        owner = any(r.get("uid") == dsuid and r.get("kind") == "DaemonSet" and r.get("controller") is True for r in pod["metadata"].get("ownerReferences", []))
        if key[0] == plugin["namespace"] and owner:
            require(n not in identity["plugin"], "multiple active device-plugin Pods on selected node")
            c, info = running_container(pod, plugin["container"], plugin["image"])
            plain_plugin(c, pod["spec"])
            identity["plugin"][n] = info
            plugin_keys.add(key)
    require(set(identity["plugin"]) == set(expected), "one ready device-plugin Pod per approved GPU node required")

    for w in workers:
        pod = pods.get((ns, w["pod"]))
        require(pod is not None and pod["spec"].get("nodeName") == w["node"], "approved Worker Pod not scheduled on approved node")
        c, info = running_container(pod, w["container"], w["image"])
        spec = pod["spec"]
        require(gpu_requested(c) == 1, "Worker must request exactly one whole GPU")
        require(not spec.get("resourceClaims") and not spec.get("ephemeralContainers"), "DRA and ephemeral containers not qualified")
        require(len(spec.get("containers", [])) == 1 and not spec.get("initContainers"), "only single-container reference Worker Pods are qualified")
        require(not c.get("envFrom") and not any(e.get("name") == "NVIDIA_VISIBLE_DEVICES" for e in c.get("env", [])), "manual Worker device visibility or opaque envFrom is not qualified")
        sec = c.get("securityContext", {})
        require(sec.get("privileged") is not True and not spec.get("hostPID") and not spec.get("hostNetwork") and not spec.get("hostIPC"), "Worker must not use privileged/host namespace mode")
        require(not any("hostPath" in v for v in spec.get("volumes", [])), "Worker hostPath is forbidden in this qualification")
        require(spec.get("automountServiceAccountToken") is False, "Worker service account token must be disabled")
        identity["workers"][w["id"]] = info

    for key, pod in pods.items():
        if key in all_worker_keys or key in plugin_keys:
            continue
        spec = pod["spec"]
        if spec.get("nodeName") not in expected or pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
            continue
        require(not spec.get("resourceClaims"), "other Pod claims dynamic resources on approved GPU node")
        for c in spec.get("containers", []) + spec.get("initContainers", []) + spec.get("ephemeralContainers", []):
            require(gpu_requested(c) == 0, "competing Pod requests GPU on selected node")
            require(not any(e.get("name") == "NVIDIA_VISIBLE_DEVICES" and e.get("value") not in ("none", "void", "") for e in c.get("env", [])), "other Pod declares NVIDIA device visibility")
    return identity, actual_cards


def validate_visibility(plan, inventory, snapshot, visibility, summary):
    identities, cards = validate_topology(plan, inventory, snapshot)
    _, _, workers = normalize_plan(plan)
    require(set(visibility) == {w["id"] for w in workers}, "missing/unknown Worker visibility evidence")
    hub = by_name(summary["workers"], lambda w: w["id"], "registered Worker")
    require(set(hub) == set(visibility), "Hub Worker IDs differ from approved Pod plan")
    for w in workers:
        direct = parse_gpu(visibility[w["id"]])
        uuid = card(direct["uuid"])
        require(uuid == w["uuid"] and (w["node"], direct["model"], direct["total_mib"]) == cards[uuid], "Pod GPU visibility differs from approved physical inventory")
        h = hub[w["id"]]
        t = h.get("telemetry") or {}
        age = h.get("telemetry_age_s")
        require(type(age) in (int, float) and math.isfinite(age) and 0 <= age <= 15, "Hub telemetry age is invalid/stale")
        require(card(h.get("physical_id")) == uuid and card(t.get("uuid")) == uuid and h.get("node") == w["node"], "Hub Worker is bound to wrong node/physical GPU")
        require(t.get("driver") == direct["driver"] and t.get("mig", "").lower() in MIG_OFF, "Hub vs Pod driver/MIG mismatch")
        require(type(h.get("capacity_bytes")) is int and h["capacity_bytes"] > 0, "Worker capacity is invalid")
    old = inventory_gate(summary, inventory, len(workers))
    require(old["eligible"], "Hub inventory gate rejected Worker state")
    require(summary.get("control_plane", {}).get("database", {}).get("mode") == "postgres", "real PostgreSQL backend required")
    return identities, {"cards": len(workers), "nodes": len(identities["nodes"]), "models": old["models"], "workers": len(identities["workers"])}


class Kubectl:
    def __init__(self, context):
        require(isinstance(context, str) and 1 <= len(context) <= 253 and not context.startswith("-") and not any(c.isspace() for c in context), "explicit valid kube context required")
        self.base = ["kubectl", "--context", context, "--request-timeout=15s"]

    def call(self, *args):
        try:
            p = subprocess.run(self.base + list(args), capture_output=True, text=True, timeout=25, check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            raise GateError("kubectl observation failed; inspect authorized cluster locally") from exc
        require(len(p.stdout) <= 32 * 1024 * 1024, "oversized Kubernetes observation")
        return p.stdout

    def version(self):
        observed = json.loads(self.call("version", "-o", "json"))
        version = observed.get("serverVersion", {}).get("gitVersion")
        require(isinstance(version, str) and re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.+-]+)?", version), "Kubernetes server version missing")
        return version

    def snapshot(self, plugin):
        return {"nodes": json.loads(self.call("get", "nodes", "-o", "json")),
                "pods": json.loads(self.call("get", "pods", "-A", "-o", "json")),
                "plugin": json.loads(self.call("-n", plugin["namespace"], "get", "daemonset", plugin["daemonset"], "-o", "json"))}

    def visible(self, ns, worker):
        return self.call("-n", ns, "exec", worker["pod"], "-c", worker["container"], "--",
                         "nvidia-smi", "--query-gpu=" + FIELDS, "--format=csv,noheader,nounits")


def strict_completion_delta(before, after, workers, jobs):
    require(type(jobs) is int and jobs > 0 and before.get("day") == after.get("day") and before.get("day") is not None, "completion ledger day changed or job count invalid")
    b, a = before["completed"], after["completed"]
    require(all(type(v) is int and v >= 0 for v in list(b.values()) + list(a.values())), "invalid completion counter")
    require(set(b) <= set(a), "completion counter disappeared")
    selected = set(workers)
    require(len(selected) == len(workers), "duplicate Worker ID in completion set")
    require(all(a.get(k, 0) == b.get(k, 0) for k in set(a) | set(b) if k not in selected), "competing Worker completion detected")
    delta = {k: a.get(k, 0) - b.get(k, 0) for k in workers}
    require(all(v > 0 for v in delta.values()) and sum(delta.values()) == jobs, "per-Worker completion coverage does not equal verified jobs")
    return delta


def live(plan, inventory, kubectl, client, admin, tenant=None, rounds=4, concurrency=32, timeout=120):
    ns, plugin, workers = normalize_plan(plan)
    start = time.monotonic()
    version = kubectl.version()
    snap = kubectl.snapshot(plugin)
    # First verify Kubernetes topology before running anything in Worker Pods.
    initial, _ = validate_topology(plan, inventory, snap)
    visibility = {w["id"]: kubectl.visible(ns, w) for w in workers}
    after = kubectl.snapshot(plugin)
    identity, summary = validate_visibility(plan, inventory, after, visibility, client.call("/admin/summary", admin))
    require(initial == identity, "Kubernetes node/Pod/container identity changed during collection")
    result = {"scope": "LIVE_READ_ONLY_KUBERNETES_GPU_CORRELATION", "inventory": summary,
              "execution": "not_requested", "qualified_workload": False, "kubernetes_server_version": version}
    if tenant is not None:
        # Existing bounded application harness checks actual jobs and per-worker
        # completion deltas. It never asserts saturation, physical HA or FTO.
        before = client.call("/admin/worker-completions", admin)
        result["workload"] = accept(client, inventory, len(workers), admin, tenant, rounds, concurrency, timeout)
        done = result["workload"].get("pass_reference_and_coverage") is True
        if done:
            jobs = result["workload"].get("successful_reference_results")
            require(jobs == len(workers) * rounds, "unexpected number of verified jobs")
            strict = strict_completion_delta(before, client.call("/admin/worker-completions", admin), [w["id"] for w in workers], jobs)
            require(strict == result["workload"]["coverage"]["per_worker"], "completion counters changed around application harness")
            result["completion_coverage_crosscheck"] = {"verified_jobs": jobs, "workers_covered": len(strict)}
        final = kubectl.snapshot(plugin)
        final_visibility = {w["id"]: kubectl.visible(ns, w) for w in workers}
        last, _ = validate_visibility(plan, inventory, final, final_visibility, client.call("/admin/summary", admin))
        # Recheck after the last GPU query as well, to catch a concurrent replacement.
        last2, _ = validate_topology(plan, inventory, kubectl.snapshot(plugin))
        require(identity == last == last2, "Kubernetes identity changed during workload; inspect receipts before retrying")
        result.update(scope="LIVE_KUBERNETES_GPU_REFERENCE_WORKLOAD", execution=result["workload"]["execution"],
                      qualified_workload=done)
    result.update(elapsed_seconds=round(time.monotonic()-start, 3),
                  limits="operator-observed dedicated cluster; not hardware attestation, throughput, physical HA, vLLM, hard VRAM isolation or FTO")
    return result


def read(path):
    require(Path(path).stat().st_size <= 32 * 1024 * 1024, "oversized input")
    return json.loads(Path(path).read_text())


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--plan", required=True)
    p.add_argument("--inventory", required=True)
    m = p.add_mutually_exclusive_group(required=True)
    m.add_argument("--offline-bundle", help="supplied observations; never live hardware evidence")
    m.add_argument("--context", help="explicit kubectl context")
    p.add_argument("--hub")
    p.add_argument("--ca")
    p.add_argument("--admin-env", default="GF_ACCEPT_ADMIN")
    p.add_argument("--tenant-env", default="GF_ACCEPT_TENANT")
    p.add_argument("--confirm-dedicated-test-cluster", action="store_true")
    p.add_argument("--execute", action="store_true")
    p.add_argument("--rounds", type=int, default=4)
    p.add_argument("--concurrency", type=int, default=32)
    p.add_argument("--timeout", type=int, default=120)
    a = p.parse_args(argv)
    try:
        plan, inventory = read(a.plan), read(a.inventory)
        if a.offline_bundle:
            require(not a.execute and not a.hub and not a.ca, "offline bundle cannot execute workload")
            b = read(a.offline_bundle)
            _, r = validate_visibility(plan, inventory, b["snapshot"], b["visibility"], b["summary"])
            out = {"scope": "OFFLINE_SUPPLIED_EVIDENCE_ONLY", "inventory": r, "qualified_workload": False, "live_gpu_validated": False}
        else:
            require(a.confirm_dedicated_test_cluster, "explicit disposable-cluster authorization required even for collection")
            require(isinstance(a.hub, str) and a.hub.startswith("https://") and a.ca, "TLS Hub and reviewed CA required")
            admin = os.environ.get(a.admin_env)
            tenant = os.environ.get(a.tenant_env) if a.execute else None
            require(admin and (not a.execute or (tenant and tenant != admin)), "separate credentials required")
            require(1 <= a.rounds <= 8 and 1 <= a.concurrency <= 64 and 10 <= a.timeout <= 600, "bounded workload arguments required")
            out = live(plan, inventory, Kubectl(a.context), HTTP(a.hub, a.ca), admin, tenant, a.rounds, a.concurrency, a.timeout)
        print(json.dumps(out, indent=2))
        return 0 if not a.execute or out.get("qualified_workload") else 2
    except (GateError, ValueError, KeyError, TypeError, AttributeError, OverflowError, OSError, RuntimeError) as exc:
        # Gate errors are static, reviewable text. Never emit raw input,
        # arbitrary tool stderr, URLs, UUIDs, credentials or Pod env data.
        detail = str(exc) if isinstance(exc, GateError) else "invalid or incomplete evidence/observation"
        print(json.dumps({"scope": "NOT_QUALIFIED", "reason": detail}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

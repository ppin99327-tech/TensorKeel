"""All data in these tests are simulated; none establishes actual GPU hardware."""
import copy
import contextlib
import io
import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from kube_gpu_gate import (GateError, GPU, validate_topology, validate_visibility, strict_completion_delta,
                           live, normalize_plan, gpu_requested, main, Kubectl)

IMG = "registry.example/gf-worker@sha256:" + "a" * 64
PLUGIN = "registry.example/device-plugin@sha256:" + "b" * 64
READY = [{"type": "Ready", "status": "True"}]


def obj(name, namespace, node, container, image, gpu=False, owner=None):
    meta = {"name": name, "namespace": namespace, "uid": "uid-" + name}
    if owner:
        meta["ownerReferences"] = [{"kind": "DaemonSet", "uid": owner, "controller": True}]
    c = {"name": container, "image": image}
    if gpu:
        c["resources"] = {"requests": {GPU: "1"}, "limits": {GPU: "1"}}
    else:
        c["args"] = ["--mig-strategy=none", "--fail-on-init-error=true", "--device-id-strategy=uuid"]
    return {"metadata": meta, "spec": {"nodeName": node, "automountServiceAccountToken": False, "containers": [c]},
            "status": {"phase": "Running", "conditions": copy.deepcopy(READY), "containerStatuses": [
                {"name": container, "ready": True, "state": {"running": {}}, "imageID": "docker-pullable://" + image, "containerID": "containerd://" + name, "restartCount": 0}]}}


def fixture(cards=2, per_node=8):
    plan = {"namespace": "gf-lab", "plugin": {"namespace": "kube-system", "daemonset": "nvdp", "container": "plugin", "image": PLUGIN}, "workers": []}
    hosts, nodes, pods, visibility, registered = {}, [], [], {}, []
    for i in range(cards):
        node, pod, worker = f"node-{i//per_node}", f"worker-{i}", f"w-{i}"
        uuid = f"GPU-00000000-0000-0000-0000-{i:012x}"
        if node not in hosts:
            hosts[node] = {"node": node, "observed": []}
            pods.append(obj("plugin-" + node, "kube-system", node, "plugin", PLUGIN, owner="ds-uid"))
        hosts[node]["observed"].append({"uuid": uuid, "model": "NVIDIA A100 80GB PCIe", "total_mib": 81920, "mig": "Disabled"})
        plan["workers"].append({"id": worker, "pod": pod, "container": "worker", "node": node, "uuid": uuid, "image": IMG})
        pods.append(obj(pod, "gf-lab", node, "worker", IMG, True))
        visibility[worker] = f"{uuid}, NVIDIA A100 80GB PCIe, 570.195.03, 81920, 80000, 36, 0, Disabled\n"
        registered.append({"id": worker, "physical_id": uuid, "node": node, "backend": "cuda", "profile": "matmul", "state": "ready",
                           "capacity_bytes": 1024, "telemetry_age_s": 1, "telemetry": {"uuid": uuid, "driver": "570.195.03", "mig": "Disabled",
                               "model": "NVIDIA A100 80GB PCIe", "total_mib": 81920}})
    for n, h in hosts.items():
        q = str(len(h["observed"]))
        nodes.append({"metadata": {"name": n, "uid": "uid-" + n}, "spec": {}, "status": {"conditions": copy.deepcopy(READY), "capacity": {GPU: q}, "allocatable": {GPU: q}}})
    ds = {"metadata": {"namespace": "kube-system", "name": "nvdp", "uid": "ds-uid", "generation": 1},
          "spec": {"template": {"spec": copy.deepcopy(pods[0]["spec"])}},
          "status": {"observedGeneration": 1, "numberReady": len(nodes), "desiredNumberScheduled": len(nodes), "updatedNumberScheduled": len(nodes)}}
    snapshot = {"nodes": {"items": nodes}, "pods": {"items": pods}, "plugin": ds}
    summary = {"workers": registered, "control_plane": {"database": {"mode": "postgres"}}}
    return plan, {"nodes": list(hosts.values())}, snapshot, visibility, summary


class GateTests(unittest.TestCase):
    def test_one_two_and_128_fixture_shape(self):
        for n in range(1, 129):
            with self.subTest(n=n):
                _, r = validate_visibility(*fixture(n))
                self.assertEqual(r["cards"], n)

    def test_simulated_inventory_is_not_eligible(self):
        p, i, s, v, h = fixture()
        i["simulation_only"] = True
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)

    def test_wrong_pod_uuid_and_duplicate_binding(self):
        p, i, s, v, h = fixture()
        v["w-1"] = v["w-0"]
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        p["workers"][1]["uuid"] = p["workers"][0]["uuid"]
        with self.assertRaises(GateError):
            normalize_plan(p)

    def test_shared_or_excess_capacity_rejected(self):
        for resource in (GPU, "nvidia.com/gpu.shared", "nvidia.com/mig-1g.10gb"):
            p, i, s, v, h = fixture()
            s["nodes"]["items"][0]["status"]["allocatable"][resource] = "4"
            with self.assertRaises(GateError):
                validate_visibility(p, i, s, v, h)

    def test_mig_and_plugin_dynamic_config_rejected(self):
        p, i, s, v, h = fixture()
        s["plugin"]["spec"]["template"]["spec"]["containers"][0]["args"].append("--config-file=/etc/config")
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        s["nodes"]["items"][0]["metadata"]["labels"] = {"nvidia.com/device-plugin.config": "external"}
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)

    def test_no_competitor_and_no_privileged_worker(self):
        p, i, s, v, h = fixture()
        s["pods"]["items"].append(obj("foreign", "other", "node-0", "foreign", IMG, True))
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        s["pods"]["items"][1]["spec"]["containers"][0]["securityContext"] = {"privileged": True}
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)

    def test_worker_visibility_override_and_sidecar_rejected(self):
        p, i, s, v, h = fixture()
        s["pods"]["items"][1]["spec"]["containers"][0]["env"] = [{"name":"NVIDIA_VISIBLE_DEVICES","value":"all"}]
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        s["pods"]["items"][1]["spec"]["containers"].append({"name":"other","image":IMG})
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)

    def test_stale_runtime_image_resource_and_plugin(self):
        p, i, s, v, h = fixture()
        s["pods"]["items"][1]["status"]["containerStatuses"][0]["imageID"] = "containerd://sha256:" + "c" * 64
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        s["plugin"]["status"]["observedGeneration"] = 0
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        s["pods"]["items"][0]["status"]["phase"] = "Pending"
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)

    def test_hub_telemetry_and_pg_must_match(self):
        for invalid in (float("nan"), -1, True, 16):
            p, i, s, v, h = fixture()
            h["workers"][0]["telemetry_age_s"] = invalid
            with self.assertRaises(GateError):
                validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        h["workers"][0]["telemetry"]["driver"] = "different"
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)
        p, i, s, v, h = fixture()
        h["control_plane"]["database"]["mode"] = "sqlite"
        with self.assertRaises(GateError):
            validate_visibility(p, i, s, v, h)

    def test_kubernetes_integer_gpu_requests(self):
        self.assertEqual(gpu_requested({"resources":{"limits":{GPU:"1"}}}), 1)
        for val in ("1m", "1.0", True, -1):
            with self.assertRaises(GateError):
                gpu_requested({"resources":{"limits":{GPU:val}}})
        with self.assertRaises(GateError):
            gpu_requested({"resources":{"requests":{GPU:1},"limits":{GPU:2}}})

    def test_completion_coverage_reject_disappearing_unexpected_counter(self):
        b = {"day":"d","completed":{"a":0,"b":0,"c":1}}
        a = {"day":"d","completed":{"a":2,"b":2,"c":1}}
        self.assertEqual(strict_completion_delta(b,a,["a","b"],4),{"a":2,"b":2})
        for c in ({"a":4,"b":0,"c":1},{"a":2,"b":2},{"a":2,"b":2,"c":2},{"a":True,"b":3,"c":1}):
            with self.assertRaises(GateError):
                strict_completion_delta(b,{"day":"d","completed":c},["a","b"],4)

    def test_live_collection_stops_on_changed_uid_before_workload(self):
        p, i, s, v, h = fixture()
        snapshots = [copy.deepcopy(s), copy.deepcopy(s)]
        snapshots[1]["pods"]["items"][1]["metadata"]["uid"] = "replacement"
        class FakeKube:
            def version(self): return "v1.34.3"
            def snapshot(self, plugin): return snapshots.pop(0)
            def visible(self, ns, w): return v[w["id"]]
        class FakeClient:
            def call(self, path, *args):
                if path == "/admin/summary": return h
                raise AssertionError("unexpected write")
        with self.assertRaises(GateError):
            live(p,i,FakeKube(),FakeClient(),"admin","tenant")

    def test_live_mock_reads_and_crosschecks_coverage(self):
        p,i,s,v,h=fixture()
        class FakeKube:
            def version(self): return "v1.34.3"
            def snapshot(self, plugin): return copy.deepcopy(s)
            def visible(self, ns, w): return v[w["id"]]
        class FakeClient:
            counters=iter([{"day":"d","completed":{}},{"day":"d","completed":{"w-0":2,"w-1":2}}])
            def call(self,path,*args):
                if path == "/admin/summary": return h
                if path == "/admin/worker-completions": return next(self.counters)
                raise AssertionError("unexpected HTTP operation")
        with patch("kube_gpu_gate.accept", return_value={"execution":"completed","pass_reference_and_coverage":True,
                            "successful_reference_results":4,"coverage":{"per_worker":{"w-0":2,"w-1":2}}}):
            r=live(p,i,FakeKube(),FakeClient(),"admin","tenant",rounds=2)
        self.assertTrue(r["qualified_workload"])
        self.assertEqual(r["kubernetes_server_version"],"v1.34.3")
        self.assertEqual(r["completion_coverage_crosscheck"],{"verified_jobs":4,"workers_covered":2})

    def test_kubectl_commands_never_mutate_cluster(self):
        p,i,s,v,h=fixture()
        from types import SimpleNamespace
        outputs = iter([json.dumps({"serverVersion":{"gitVersion":"v1.34.3"}}),json.dumps(s["nodes"]),json.dumps(s["pods"]),json.dumps(s["plugin"]),v["w-0"]])
        with patch("kube_gpu_gate.subprocess.run", side_effect=lambda *a,**kw:SimpleNamespace(stdout=next(outputs))) as shell:
            k=Kubectl("isolated-lab")
            self.assertEqual(k.version(),"v1.34.3")
            self.assertEqual(k.snapshot(p["plugin"]),s)
            self.assertEqual(k.visible("gf-lab",p["workers"][0]),v["w-0"])
        commands=[call.args[0] for call in shell.call_args_list]
        self.assertTrue(all(c[:4]==["kubectl","--context","isolated-lab","--request-timeout=15s"] for c in commands))
        self.assertIn("--",commands[-1])
        self.assertEqual(commands[-1][commands[-1].index("--")+1],"nvidia-smi")
        self.assertFalse(any(any(x in c for x in ("apply","delete","patch","create")) for c in commands))

    def test_live_mock_worker_change_after_workload_rejected(self):
        p,i,s,v,h=fixture()
        replaced=copy.deepcopy(s)
        replaced["pods"]["items"][1]["status"]["containerStatuses"][0]["restartCount"]=1
        class FakeKube:
            def version(self): return "v1.34.3"
            snaps=iter([s,s,replaced,replaced])
            def snapshot(self,plugin): return copy.deepcopy(next(self.snaps))
            def visible(self,ns,w): return v[w["id"]]
        class FakeClient:
            counts=iter([{"day":"d","completed":{}},{"day":"d","completed":{"w-0":2,"w-1":2}}])
            def call(self,path,*args):
                if path=="/admin/summary": return h
                if path=="/admin/worker-completions": return next(self.counts)
                raise AssertionError("unexpected")
        with patch("kube_gpu_gate.accept",return_value={"execution":"completed","pass_reference_and_coverage":True,
                   "successful_reference_results":4,"coverage":{"per_worker":{"w-0":2,"w-1":2}}}):
            with self.assertRaises(GateError):
                live(p,i,FakeKube(),FakeClient(),"admin","tenant",rounds=2)

    def test_cli_offline_evidence_never_qualifies_live_gpu(self):
        p,i,s,v,h=fixture()
        with tempfile.TemporaryDirectory() as d:
            paths = []
            for key, data in (("plan",p),("inventory",i),("bundle",{"snapshot":s,"visibility":v,"summary":h,"synthetic_test_only":True})):
                f = Path(d)/(key+".json")
                f.write_text(json.dumps(data))
                paths.append(str(f))
            argv = ["--plan",paths[0],"--inventory",paths[1],"--offline-bundle",paths[2]]
            with contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(main(argv),0)
            r=json.loads(out.getvalue())
            self.assertEqual(r["scope"],"OFFLINE_SUPPLIED_EVIDENCE_ONLY")
            self.assertFalse(r["live_gpu_validated"])
            self.assertFalse(r["qualified_workload"])
            with contextlib.redirect_stderr(io.StringIO()), patch("kube_gpu_gate.Kubectl") as kube:
                self.assertEqual(main(["--plan",paths[0],"--inventory",paths[1],"--context","lab"]),2)
                kube.assert_not_called()


if __name__ == "__main__":
    unittest.main()

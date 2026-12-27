"""Read-only normalized hardware observation adapter.

An authenticated operator's external monitor is authoritative for its own
readings, not cryptographically attested by this adapter. Legacy and fixture
snapshots are dry-run only. No physical reset/power control or live BMC access.
"""
import argparse, hashlib, json, os, re, time, urllib.request
from pathlib import Path
from faults import validate_fault
from worker import NoRedirect

MAX_SNAPSHOT_BYTES = 256 * 1024
MAX_GPU_ROWS = 128
MAX_PSU_ROWS = 64
MAX_AGE_SECONDS = 300
MAX_FUTURE_SECONDS = 30
UUID = re.compile(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")


def _unique_object(pairs):
    result = {}
    for key, val in pairs:
        if key in result:
            raise ValueError("duplicate snapshot key")
        result[key] = val
    return result


def _reject_constant(_):
    raise ValueError("non-finite JSON number")


def load_snapshot(path):
    with Path(path).open("rb") as stream:
        raw = stream.read(MAX_SNAPSHOT_BYTES + 1)
    if len(raw) > MAX_SNAPSHOT_BYTES:
        raise ValueError("snapshot exceeds byte limit")
    try:
        return json.loads(raw, object_pairs_hook=_unique_object, parse_constant=_reject_constant)
    except (RecursionError, UnicodeError) as exc:
        raise ValueError("invalid snapshot encoding or nesting") from exc


def _shape(value, allowed, required=()):
    if type(value) is not dict or set(value) - set(allowed) or not set(required) <= set(value):
        raise ValueError("invalid observation object")


def _name(value):
    if not isinstance(value, str) or not NAME.fullmatch(value):
        raise ValueError("invalid observation identifier")
    return value


def _rows(value, maximum):
    if type(value) is not list or len(value) > maximum:
        raise ValueError("invalid observation rows")
    return value


def _number(value, minimum, maximum):
    if type(value) not in (int, float) or not minimum <= value <= maximum:
        raise ValueError("invalid observation measurement")
    return value


def _boolean(obj, key):
    if key in obj and type(obj[key]) is not bool:
        raise ValueError("invalid observation boolean")


def _counter_delta(obj, previous, current):
    if previous not in obj and current not in obj:
        return 0
    a, b = obj.get(previous), obj.get(current)
    if any(type(v) is not int or not 0 <= v < 2**64 for v in (a, b)):
        raise ValueError("missing or invalid counter pair")
    # Counter reset/wrap is not evidence of an uncorrectable error.
    return max(0, b - a)


def memory_available(meminfo):
    if not isinstance(meminfo, str) or len(meminfo) > 32768:
        raise ValueError("invalid memory observation")
    fields = {}
    for line in meminfo.splitlines():
        match = re.fullmatch(r"(MemTotal|MemAvailable):\s*(\d{1,16})\s*kB", line.strip())
        if match:
            key = match[1]
            if key in fields:
                raise ValueError("duplicate memory observation")
            fields[key] = int(match[2])
    if fields.get("MemTotal", 0) <= 0 or not 0 <= fields.get("MemAvailable", -1) <= fields["MemTotal"]:
        raise ValueError("missing/invalid memory observation")
    return fields["MemAvailable"] / fields["MemTotal"]


def _provenance(snapshot, now, require_live):
    if "provenance" not in snapshot:
        if require_live:
            raise ValueError("explicit site-monitor provenance required for submission")
        return "legacy-unverified"
    p = snapshot["provenance"]
    _shape(p, ("kind", "collector", "observed_at"), ("kind", "collector", "observed_at"))
    if p["kind"] not in ("site-monitor", "fixture"):
        raise ValueError("invalid provenance kind")
    collector = _name(p["collector"])
    ts = _number(p["observed_at"], 0, 10**11)
    if require_live:
        if p["kind"] != "site-monitor":
            raise ValueError("fixture submission prohibited")
        if not -MAX_FUTURE_SECONDS <= now - ts <= MAX_AGE_SECONDS:
            raise ValueError("stale or future observation")
    # Stable provenance survives retries; never encode receipt-time age in detail.
    return f"{p['kind']}(self-reported), collector={collector}, observed_at_unix={ts}"


def normalize(snapshot, *, require_live=False, now=None):
    _shape(snapshot, ("node", "observation_id", "provenance", "meminfo", "memory_warning_fraction",
                      "edac_ue_previous", "edac_ue_current", "gpus", "expected_power_on",
                      "power_state", "power_supplies", "node_unreachable"), ("node", "observation_id"))
    node, obs = _name(snapshot["node"]), _name(snapshot["observation_id"])
    provenance = _provenance(snapshot, time.time() if now is None else now, require_live)
    out = []

    def add(scope, target, code, detail):
        validate_fault(scope, code)
        eid = hashlib.sha256(json.dumps([obs, scope, target, code], separators=(",", ":")).encode()).hexdigest()
        out.append(dict(event_id=eid, scope=scope, target=target, code=code,
                        detail=f"[{provenance}] {detail}"))

    if "memory_warning_fraction" in snapshot and "meminfo" not in snapshot:
        raise ValueError("memory policy requires memory observation")
    if "meminfo" in snapshot:
        avail = memory_available(snapshot["meminfo"])
        threshold = _number(snapshot.get("memory_warning_fraction", .05), .01, .2)
        if avail < threshold:
            add("node", node, "host_memory_pressure", f"host MemAvailable ratio {avail:.3f} below configured {threshold:.3f}")
    delta = _counter_delta(snapshot, "edac_ue_previous", "edac_ue_current")
    if delta:
        add("node", node, "host_memory_uncorrectable", f"EDAC uncorrectable delta {delta}")
    seen = set()
    for g in _rows(snapshot.get("gpus", []), MAX_GPU_ROWS):
        _shape(g, ("uuid", "xid", "new_event", "dbe_previous", "dbe_current",
                   "temperature_c", "warning_threshold_c"), ("uuid",))
        uid = g["uuid"]
        if not isinstance(uid, str) or not UUID.fullmatch(uid):
            raise ValueError("physical NVIDIA UUID required")
        uid = "GPU-" + uid[4:].lower()
        if uid in seen:
            raise ValueError("duplicate GPU observation")
        seen.add(uid)
        _boolean(g, "new_event")
        if "new_event" in g and "xid" not in g:
            raise ValueError("new_event requires Xid")
        if "xid" in g and (type(g["xid"]) is not int or not 0 <= g["xid"] <= 65535):
            raise ValueError("invalid Xid")
        # Xid 79 is a device accessibility alert. Other Xids need operator triage.
        if g.get("xid") == 79 and g.get("new_event") is True:
            add("gpu", uid, "gpu_xid_critical", "new Xid 79 reported by observer")
        delta = _counter_delta(g, "dbe_previous", "dbe_current")
        if delta:
            add("gpu", uid, "gpu_ecc_uncorrectable", f"volatile double-bit ECC counter delta {delta}")
        if "warning_threshold_c" in g and "temperature_c" not in g:
            raise ValueError("temperature policy requires reading")
        if "temperature_c" in g:
            temp = _number(g["temperature_c"], -40, 125)
            threshold = _number(g.get("warning_threshold_c", 85), 60, 110)
            if temp >= threshold:
                add("gpu", uid, "gpu_temperature_warning", f"temperature {temp:g} C exceeds observer warning policy")
    _boolean(snapshot, "expected_power_on")
    _boolean(snapshot, "node_unreachable")
    if "power_state" in snapshot and snapshot["power_state"] not in ("On", "Off", "PoweringOn", "PoweringOff", "Unknown"):
        raise ValueError("invalid power state")
    if snapshot.get("expected_power_on") is True and snapshot.get("power_state") == "Off":
        add("node", node, "power_lost", "independent power observer reports node off unexpectedly")
    degraded = False
    for psu in _rows(snapshot.get("power_supplies", []), MAX_PSU_ROWS):
        _shape(psu, ("Status",), ("Status",))
        status = psu["Status"]
        _shape(status, ("Health",), ("Health",))
        if status["Health"] not in ("OK", "Warning", "Critical", "Unknown"):
            raise ValueError("invalid PSU health")
        degraded |= status["Health"] in ("Warning", "Critical")
    if degraded and snapshot.get("power_state") == "On":
        add("node", node, "psu_redundancy_lost", "one or more PSU health observations degraded while node is powered")
    if snapshot.get("node_unreachable") is True:
        add("node", node, "node_unreachable", "independent monitor reported node unreachable")
    return out


def submit(endpoint, token, snapshot):
    if not endpoint.startswith("https://"):
        raise ValueError("HTTPS hardware observer endpoint required")
    events = normalize(snapshot, require_live=True)
    opener = urllib.request.build_opener(NoRedirect())
    for event in events:
        # Re-check age before each event; a delayed multi-event transfer must not
        # submit observations once they exceed freshness policy.
        _provenance(snapshot, time.time(), True)
        req = urllib.request.Request(endpoint.rstrip("/") + "/hardware/event",
                                     data=json.dumps(event).encode(),
                                     headers={"Content-Type": "application/json", "Authorization": "Bearer " + token},
                                     method="POST")
        with opener.open(req, timeout=8) as response:
            result = response.read(65537)
            if len(result) > 65536:
                raise ValueError("observer response exceeds byte limit")
            print(result.decode())


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot", required=True)
    p.add_argument("--host-meminfo", action="store_true", help="dry-run local Linux host meminfo, not remote-site evidence")
    p.add_argument("--send-to")
    p.add_argument("--token-env", default="OBSERVER_TOKEN")
    a = p.parse_args()
    try:
        value = load_snapshot(a.snapshot)
        if a.host_meminfo:
            if type(value) is not dict:
                p.error("snapshot object required")
            if a.send_to:
                p.error("local meminfo augmentation is dry-run only")
            value["meminfo"] = Path("/proc/meminfo").read_text()
            value["provenance"] = {"kind": "fixture", "collector": "local-meminfo-preview", "observed_at": time.time()}
        if a.send_to:
            token = os.environ.get(a.token_env, "")
            if len(token) < 16:
                p.error("observer token required")
            submit(a.send_to, token, value)
        else:
            print(json.dumps(normalize(value), indent=2))
    except (ValueError, OSError) as exc:
        p.error(str(exc))

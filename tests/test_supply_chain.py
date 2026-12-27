import json,re,unittest,datetime as dt,tempfile,contextlib,io
from pathlib import Path
from ci_image_audit import vulnerability_gate,qualify_inventory,main
from verify_scan_evidence import recover

ROOT=Path(__file__).resolve().parents[1]
class ImageAudit(unittest.TestCase):
    def test_gate_fail_closed(self):
        self.assertFalse(vulnerability_gate([])["blocked"])
        for severity in ("High","Critical","UNKNOWN","new-severity",None):
            m={"vulnerability":{"severity":severity,"id":"fixture"}}
            self.assertTrue(vulnerability_gate([m])["blocked"])
        self.assertTrue(vulnerability_gate([{}])["blocked"])
        self.assertFalse(vulnerability_gate([{"vulnerability":{"severity":"Medium","id":"fixture"}}])["blocked"])
        with self.assertRaises(ValueError):vulnerability_gate(None)
    def test_actual_image_inventory_contract_and_raw_log_recovery(self):
        image="sha256:"+"f"*64;now=dt.datetime.now(dt.timezone.utc)
        native={"source":{"type":"image","metadata":{"imageID":image}},"descriptor":{"name":"syft","version":"1.58.0"},
                "artifacts":[{"name":"fixture","version":"1","type":"python"},{"name":"musl","version":"1","type":"apk"}]}
        cdx={"bomFormat":"CycloneDX","components":[{"name":"fixture"}]}
        grype={"descriptor":{"name":"grype","version":"0.124.0"},"matches":[{"vulnerability":{"id":"fixture-cve","severity":"High"},"artifact":{"name":"fixture","version":"1","type":"python"}}]}
        db={"valid":True,"built":now.isoformat()};pip=[{"name":"fixture","version":"1"}]
        self.assertFalse(qualify_inventory(native,cdx,grype,db,image,pip,now)["engineering_scan_passed"])
        for args in ((native,cdx,grype,db,"sha256:"+"a"*64,pip),
                     (native,cdx,dict(grype,ignoredMatches=[{}]),db,image,pip),
                     (native,cdx,grype,dict(db,built=(now-dt.timedelta(hours=73)).isoformat()),image,pip),
                     (native,cdx,grype,db,image,[{"name":"missing","version":"1"}])):
            with self.assertRaises(ValueError):qualify_inventory(*args,now=now)
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);v="pgonly-s3"
            for name,obj in ((v+".syft.json",native),(v+".cdx.json",cdx),(v+".grype.json",grype),(v+"-pip.json",pip),("db.json",db)):
                (p/name).write_text(json.dumps(obj))
            log=io.StringIO()
            with contextlib.redirect_stdout(log):self.assertTrue(main(p,v,image)["blocked"])
            (p/"private.log").write_text(log.getvalue())
            report=recover(p/"private.log",p/"recovered","candidate")
            self.assertTrue(report["all_evidence_consistent"])
            self.assertTrue(report["variants"][v]["native_and_grype_verified"])
            self.assertFalse(report["engineering_all_clear"])
            missing="\n".join(line for line in log.getvalue().splitlines() if not line.startswith("AUDIT_RAW "+v+" grype"))
            (p/"missing.log").write_text(missing)
            with self.assertRaises(ValueError):recover(p/"missing.log",p/"incomplete","candidate")
    def test_lock_exact_wheel_inventory(self):
        inventory=json.loads((ROOT/"evidence/python-wheel-inventory.json").read_text())
        inv={r["name"]:(r["version"],r["sha256"]) for r in inventory["packages"]}
        versions={}
        for lock in ("requirements-ha-linux-amd64-py312.lock","requirements-ha-s3-linux-amd64-py312.lock"):
            entries={}
            for line in (ROOT/lock).read_text().splitlines():
                if not line or line.startswith("#"):continue
                m=re.fullmatch(r"([a-z0-9-]+)==([^ ]+) --hash=sha256:([a-f0-9]{64})",line)
                self.assertIsNotNone(m)
                name,version,digest=m.groups()
                self.assertNotIn(name,entries)
                entries[name]=(version,digest)
                self.assertEqual(entries[name],inv[name])
            versions[lock]=entries
        ha,s3=versions.values()
        self.assertEqual(set(s3),set(inv))
        self.assertEqual(set(ha),{"psycopg","psycopg-binary","typing-extensions"})
        self.assertTrue(ha.items()<=s3.items())
        for prefix in ("requirements-ha", "requirements-ha-s3"):
            glibc=(ROOT/f"{prefix}-linux-amd64-py312.lock").read_text()
            musl=(ROOT/f"{prefix}-linux-amd64-musl-py312.lock").read_text()
            parse=lambda content:{ln.split("==")[0]:ln.split("==")[1].split(" --hash=sha256:") for ln in content.splitlines() if ln and not ln.startswith("#")}
            a,b=parse(glibc),parse(musl)
            self.assertEqual(set(a),set(b))
            self.assertEqual({k:v[0] for k,v in a.items()},{k:v[0] for k,v in b.items()})
            self.assertNotEqual(a["psycopg-binary"][1],b["psycopg-binary"][1])
            self.assertEqual({k:v for k,v in a.items() if k!="psycopg-binary"},{k:v for k,v in b.items() if k!="psycopg-binary"})
        pip=json.loads((ROOT/"evidence/pip-wheel-inventory.json").read_text())
        self.assertIn(f"pip=={pip['version']} --hash=sha256:{pip['sha256']}",(ROOT/"requirements-pip.lock").read_text())

    def test_alpine_security_versions_match_observed_index(self):
        path=ROOT/"alpine-v325-security-packages.lock"
        observed=json.loads((ROOT/"evidence/supply-chain/alpine-index-lock-evidence.json").read_text())
        pairs=[line.split("=",1) for line in path.read_text().splitlines() if line and not line.startswith("#")]
        self.assertEqual(len(pairs),len(dict(pairs)))
        self.assertEqual(dict(pairs),{name:p["version"] for name,p in observed["packages"].items()})
        for name in ("busybox","busybox-binsh","ssl_client"):
            self.assertEqual(dict(pairs)[name],"1.38.0-r13")
        self.assertEqual(dict(pairs)["krb5-libs"],"1.22.5-r0")
        self.assertEqual(dict(pairs)["sqlite-libs"],"3.54.1-r1")
        self.assertEqual(dict(pairs)["openssl"],"3.5.10-r0")
        docker=(ROOT/"Dockerfile.ha").read_text()
        self.assertIn("apk add --no-cache --upgrade",docker)
        self.assertNotIn("--allow-untrusted",docker)

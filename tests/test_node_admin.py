"""Actual existing admin HTTP gate, local enrollment registry and signed fixture."""
import hashlib,http.client,json,os,tempfile,threading,time,unittest
from pathlib import Path
from unittest.mock import patch
from gateway import create_server
from test_serving_integration import hub
from node_enrollment import EnrollmentRegistry,sign_report
from node_admin import NodeAdmin
from test_node_enrollment import report,KEY

class EnrollmentAdminTest(unittest.TestCase):
    def test_http_challenge_signature_and_readonly_inventory(self):
        with tempfile.TemporaryDirectory() as d,patch.dict(os.environ,{"GF_TEST_ENROLL":KEY.hex()}):
            h=hub();admin=NodeAdmin(registry=EnrollmentRegistry(Path(d)/"registry.db"),operator_env={"node-op":"GF_TEST_ENROLL"})
            tokens={"admin":"local-admin-fixture","viewer":"local-viewer-fixture","tenant":"local-tenant-fixture"}
            roles={"admin":("admin","admin"),"viewer":("viewer","v"),"tenant":("tenant","team-a")}
            s=create_server(h,{hashlib.sha256(v.encode()).digest():roles[k] for k,v in tokens.items()},"127.0.0.1",0,node_admin=admin)
            t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
            def call(method,body=None,role="admin"):
                c=http.client.HTTPConnection("127.0.0.1",s.server_port,timeout=3)
                try:
                    c.request(method,"/admin/node-enrollment",json.dumps(body).encode() if body else None,{"Authorization":"Bearer "+tokens[role],"Content-Type":"application/json"})
                    r=c.getresponse();return r.status,json.loads(r.read())
                finally:c.close()
            try:
                request={"action":"challenge","node_id":"node-a","revision":1,"operator":"node-op"}
                self.assertEqual(call("POST",request,"viewer")[0],403)
                self.assertEqual(call("GET",role="tenant")[0],403)
                status,ch=call("POST",request);self.assertEqual(status,200,ch)
                env=sign_report(report(at=int(time.time())),ch,KEY)
                status,r=call("POST",{"action":"register","envelope":env})
                self.assertEqual(status,200,r);self.assertFalse(r["eligible_for_scheduling"])
                self.assertEqual(call("POST",{"action":"register","envelope":env})[0],400)
                status,out=call("GET",role="viewer");self.assertEqual(status,200);self.assertEqual(out["total_devices"],1)
                self.assertFalse(out["physical_hardware_proven"]);self.assertNotIn(KEY.hex(),json.dumps(out));self.assertEqual(len(h.workers),1)
                snap=Path(d)/"snapshot.json";snap.write_text(json.dumps(admin.registry.snapshot()));snap.chmod(0o600)
                readonly=NodeAdmin(snapshot_path=snap)
                x=readonly.status();self.assertEqual(x["total_devices"],1);self.assertFalse(x["coordinator_enabled"])
            finally:s.shutdown();s.server_close();t.join();admin.close();h.close()

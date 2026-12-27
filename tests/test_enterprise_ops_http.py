import json
import unittest
from test_api_contract import Contract as Base
# alias methods rather than subclass (avoids re-running legacy tests)
class EnterpriseHTTP(unittest.TestCase):
    setUp=Base.setUp;tearDown=Base.tearDown;call=Base.call;valid=Base.valid
    def test_actual_gateway_privacy_and_readonly(self):
        r=self.valid("GET","/admin/enterprise-planning","viewer")
        self.assertEqual(r["scope"],"READ_ONLY_ENTERPRISE_PLANNING")
        self.assertEqual(r["actions_executed"],0)
        d=self.valid("GET","/admin/diagnostic-summary","viewer")
        self.assertEqual(d["scope"],"AGGREGATE_ONLY")
        self.assertIs(d["hardware_verified"],False)
        self.assertNotIn("profile",d)
        self.assertEqual(self.call("GET","/admin/diagnostic-summary","a")[0],403)
        self.assertEqual(self.call("GET","/admin/enterprise-planning")[0],401)
    def test_operator_ui_exact_scenario_and_not_tenant(self):
        body={"pool":"static","profile":"matmul","demand_per_minute":60,"sla_p90_seconds":3,"reserve_fraction":.2,
              "benchmark":{"profile":"matmul","scope":"operator_measured","sample_count":20,"observed_at":self.h._now(),"per_unit_per_minute":30,"p90_seconds":1}}
        result=self.valid("POST","/admin/capacity-plan","admin",body)
        self.assertEqual(result["scenario"]["required_operating_units"],3)
        self.assertIsNone(result["scenario"]["physical_gpu_count_recommended"])
        self.assertEqual(self.call("POST","/admin/capacity-plan","viewer",body)[0],403)
        self.assertEqual(self.call("POST","/admin/capacity-plan","admin",dict(body,secret="never"))[0],400)

    def test_live_diagnostic_export_rbac_audit_and_fail_closed(self):
        import hashlib
        from enterprise_ops import canonical
        from pgstore import StorageUnavailable
        from unittest.mock import patch
        path="/admin/diagnostic-export"
        for role in ("viewer","a","read","submit","worker","metrics"):
            self.assertEqual(self.call("POST",path,role,{})[0],403,role)
        self.assertEqual(self.call("POST",path,None,{})[0],401)
        self.assertEqual(self.call("POST",path,"operator",{"include_secrets":True})[0],400)
        self.assertEqual(len(self.h.events()),0)
        for role in ("operator","admin"):
            e=self.valid("POST",path,role,{});digest=e.pop("sha256")
            self.assertEqual(digest,hashlib.sha256(canonical(e)).hexdigest())
            self.assertNotIn("secret-fixture-token",json.dumps(e))
            self.assertEqual(e["scope"],"AGGREGATE_ONLY_NO_CUSTOMER_RECORDS")
            self.assertTrue(any(x["code"]=="offline_worker" for x in e["triage"]))
            events=[v for v in self.h.events() if v["action"]=="diagnostic_export"]
            self.assertTrue(any(v["reason"]==digest and v["actor"]==("op" if role=="operator" else "admin") for v in events))
        with patch.object(self.h,"diagnostic_export_audit",side_effect=StorageUnavailable("private DB secret")):
            status,raw,_=self.call("POST",path,"operator",{})
            self.assertEqual(status,503);self.assertNotIn(b"private DB secret",raw);self.assertNotIn(b"diagnostic",raw)
        with patch.object(self.h,"summary",return_value={"workers":"invalid"}):
            status,raw,_=self.call("POST",path,"operator",{})
            self.assertEqual(status,503);self.assertNotIn(b"sha256",raw)
        self.assertEqual(len(self.h.events()),2)

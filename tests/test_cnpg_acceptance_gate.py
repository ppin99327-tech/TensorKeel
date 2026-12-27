"""Offline guard/health-check fixtures; not actual K8s or CNPG acceptance."""
import json
import unittest
from unittest.mock import patch

import ci_cnpg_failover as gate


class CNPGGate(unittest.TestCase):
    def test_destructive_target_requires_kind_identity(self):
        data={"Config":{"Labels":{"io.x-k8s.kind.cluster":gate.N,"io.x-k8s.kind.role":"worker"}},
              "State":{"Running":True}}
        node=sorted(gate.WORKERS)[0]
        responses=[gate.CONTEXT+"\n","\n".join(gate.WORKERS|{gate.CP}),json.dumps([data])]
        with patch.object(gate.subprocess,"check_output",side_effect=responses):
            gate.verify_disposable_node(node)
        with patch.object(gate.subprocess,"check_output",return_value="production"):
            with self.assertRaises(AssertionError):gate.verify_disposable_node(node)
        data["Config"]["Labels"]["io.x-k8s.kind.cluster"]="someone-elses-cluster"
        with patch.object(gate.subprocess,"check_output",side_effect=[gate.CONTEXT,"\n".join(gate.WORKERS|{gate.CP}),json.dumps([data])]):
            with self.assertRaises(AssertionError):gate.verify_disposable_node(node)

    def test_rw_service_requires_exact_endpoint_and_sql_primary(self):
        def endpoints(pods):
            return {"items":[{"endpoints":[{"targetRef":{"name":n},"conditions":{"ready":r}} for n,r in pods]}]}
        with patch.object(gate,"obj",return_value=endpoints([("new",True),("old",False)])),patch.object(gate,"pg_sql",return_value="f"):
            self.assertTrue(gate.service_primary("new"))
        with patch.object(gate,"obj",return_value=endpoints([("new",True),("old",True)])),patch.object(gate,"pg_sql",return_value="f"):
            self.assertFalse(gate.service_primary("new"))
        with patch.object(gate,"obj",return_value=endpoints([("new",True)])),patch.object(gate,"pg_sql",return_value="t"):
            self.assertFalse(gate.service_primary("new"))

    def test_transient_null_endpoints_never_pass_or_abort_promotion_poll(self):
        # Actual hosted failover returned a null endpoints list while the
        # service was switching. It must remain unready (not TypeError).
        for fixture in ({"items":None},{"items":[{"endpoints":None}]},
                        {"items":[{"endpoints":[{"conditions":None,"targetRef":None}]}]}):
            with self.subTest(fixture=fixture),patch.object(gate,"obj",return_value=fixture),patch.object(gate,"pg_sql") as sql:
                self.assertFalse(gate.service_primary("new"))
                sql.assert_not_called()
        fixture={"items":[{"endpoints":[{"conditions":{"ready":True},"targetRef":None}]}]}
        with patch.object(gate,"obj",return_value=fixture),patch.object(gate,"pg_sql") as sql:
            self.assertFalse(gate.service_primary("new"))
            sql.assert_not_called()

    def test_ready_quorum_requires_distinct_healthy_nodes_and_two_streams(self):
        pods=[{"metadata":{"name":f"p{i}","uid":str(i)},"spec":{"nodeName":n},
               "status":{"conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"imageID":"sha256:fixture"}]}}
              for i,n in enumerate(sorted(gate.WORKERS|{gate.CP}))]
        cluster={"status":{"currentPrimary":"p0","readyInstances":3}}
        def obj(*args):return cluster if args[1]=="cluster" else {"items":pods}
        def sql(p,query):
            if query=="SHOW server_version":return "synthetic"
            if "pg_is_in_recovery" in query:return "f" if p=="p0" else "t"
            return "2"
        with patch.object(gate,"obj",side_effect=obj),patch.object(gate,"service_primary",return_value=True),patch.object(gate,"pg_sql",side_effect=sql):
            self.assertEqual(gate.stable_cluster()["streaming_quorum_standbys"],2)
            pods[1]["spec"]["nodeName"]=pods[0]["spec"]["nodeName"]
            self.assertIsNone(gate.stable_cluster())
        pods[1]["spec"]["nodeName"]="other-node"
        with patch.object(gate,"obj",side_effect=obj),patch.object(gate,"service_primary",return_value=True),patch.object(gate,"pg_sql",side_effect=lambda p,q:"1" if "pg_stat_replication" in q else sql(p,q)):
            self.assertIsNone(gate.stable_cluster())

    def test_terminating_hub_pod_excluded(self):
        p={"metadata":{"deletionTimestamp":"now"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}
        self.assertFalse(gate.ready_pod(p))


if __name__=="__main__":unittest.main()

import unittest,uuid,tempfile,os,json
from hub import Hub,Policy,WorkerPolicy
from broker import BrokerError,CPUBackend
from deploy.inventory import generate
from hardware_observer import normalize
P={"op":"matmul","a":[[2]],"b":[[3]]}
def uid(i):return "GPU-"+str(uuid.UUID(int=i+1))
def sample(u):return dict(uuid=u,model="SIMULATION",driver="fixture",mig="Disabled",total_mib=40960,free_mib=38000,temperature_c=55,util_pct=0)
def mk(n,clock=lambda:1000,**kw):
    w={str(i):WorkerPolicy("node"+str(i//2),uid(i),"matmul",1000000,1,backend="cuda",rack="rack"+str(i//4),power_domain="feed"+str(i//4)) for i in range(n)}
    obs={"observer":{"gpu":[uid(i) for i in range(n)],"node":list({x.node for x in w.values()}),"rack":list({x.rack for x in w.values()}),"power_domain":list({x.power_domain for x in w.values()})}}
    t={"a":Policy(1,512,10**9,1000000,("matmul",),max_running=512)}
    h=Hub(":memory:",t,w,clock=clock,retry_pure_matmul=1,observers=obs,**kw)
    sessions={}
    for i in range(n):sessions[str(i)]=str(uuid.uuid4());h.register(str(i),sessions[str(i)],uid(i),sample(uid(i)))
    return h,sessions
def done(h,k,s,b):
    return h.finish(k,s,b["lease"],[{"id":j["id"],"status":"succeeded","result":CPUBackend().batch([j["payload"]])[0]} for j in b["jobs"]],0)
class Faults(unittest.TestCase):
    def test_single_gpu_warning_critical_and_manual_recovery(self):
        h,s=mk(2)
        try:
            j=h.submit("a","matmul",P,"x");b=h.claim("0",s["0"],"p")
            warning=h.hardware_event("observer","warn","gpu",uid(0),"gpu_temperature_warning","fixture temp")
            self.assertEqual(warning["affected_slots"],1)
            self.assertEqual(h.get("a",j)["status"],"running") # warning drains, doesn't kill
            done(h,"0",s["0"],b);j2=h.submit("a","matmul",P,"y")
            self.assertFalse(h.claim("0",s["0"],"2")["jobs"])
            with self.assertRaises(BrokerError):h.clear_fault(warning["id"],"not inspected",False,"ops")
            h.clear_fault(warning["id"],"safe after inspection",True,"ops")
            b=h.claim("0",s["0"],"3")
            f=h.hardware_event("observer","crit","gpu",uid(0),"gpu_ecc_uncorrectable","fixture")
            self.assertEqual(h.get("a",j2)["status"],"queued")
            self.assertTrue(h.hardware_event("observer","crit","gpu",uid(0),"gpu_ecc_uncorrectable","fixture")["duplicate"])
            self.assertTrue(h.hardware_event("observer","crit2","gpu",uid(0),"gpu_ecc_uncorrectable","same still present")["coalesced"])
            with self.assertRaises(BrokerError):done(h,"0",s["0"],b)
            r=h.claim("1",s["1"],"retry");self.assertEqual(r["jobs"][0]["id"],j2);done(h,"1",s["1"],r)
            with self.assertRaises(BrokerError):h.recover_worker("0","checked",True,"ops")
            h.clear_fault(f["id"],"fault removed",True,"ops")
            with self.assertRaises(BrokerError):h.recover_worker("0","not isolated",False,"ops")
            self.assertTrue(h.recover_worker("0","old process stopped and GPU healthy",True,"ops")["fresh_registration_required"])
            with self.assertRaises(BrokerError):h.claim("0",s["0"],"old")
            with self.assertRaises(BrokerError):h.register("0",s["0"],uid(0),sample(uid(0)))
            new=str(uuid.uuid4());h.register("0",new,uid(0),sample(uid(0)))
            self.assertEqual(h.summary()["workers"][0]["state"],"ready")
        finally:h.close()
    def test_node_memory_and_power_domain_multiple_faults(self):
        h,s=mk(8)
        try:
            jobs=[h.submit("a","matmul",P,str(i)) for i in range(8)]
            leases={k:h.claim(k,s[k],"p") for k in s}
            m=h.hardware_event("observer","mem","node","node0","host_memory_uncorrectable","ECC fixture");self.assertEqual(m["affected_slots"],2)
            w=h.hardware_event("observer","psu","power_domain","feed1","psu_redundancy_lost","PSU fixture")
            self.assertEqual(w["affected_slots"],4)
            self.assertTrue(all(h.get("a",j["id"])["status"]=="running" for k in ("4","5","6","7") for j in leases[k]["jobs"]))
            f=h.hardware_event("observer","power","power_domain","feed1","power_lost","PDU off")
            self.assertEqual(f["affected_slots"],4)
            self.assertEqual(sum(x["state"]=="quarantined" for x in h.summary()["workers"]),6)
            for k in ("0","1","4","5","6","7"):
                with self.assertRaises(BrokerError):done(h,k,s[k],leases[k])
            for k in ("2","3"):done(h,k,s[k],leases[k])
            remaining=[]
            for i in range(6):
                k=str(2+i%2);b=h.claim(k,s[k],"retry"+str(i));remaining+=b["jobs"];done(h,k,s[k],b)
            self.assertEqual(len(remaining),6)
            self.assertTrue(all(h.get("a",j)["status"]=="succeeded" for j in jobs))
            # One domain warning and severe incident overlap; clearing one doesn't allow recovery.
            h.clear_fault(f["id"],"power serviced",True,"ops")
            with self.assertRaises(BrokerError):h.recover_worker("4","checked",True,"ops")
            h.clear_fault(w["id"],"redundancy restored",True,"ops")
            self.assertTrue(h.recover_worker("4","old work stopped",True,"ops")["fresh_registration_required"])
        finally:h.close()
    def test_rack_network_partition_and_unauthorized(self):
        h,s=mk(8)
        try:
            with self.assertRaises(BrokerError):h.hardware_event("bad","x","rack","rack0","rack_network_down","untrusted")
            with self.assertRaises(BrokerError):h.hardware_event("observer","x","rack","other","rack_network_down","not approved")
            f=h.hardware_event("observer","a","rack","rack0","rack_network_down","fabric offline")
            self.assertEqual(f["affected_slots"],4)
            self.assertEqual(sum(x["state"]=="quarantined" for x in h.summary()["workers"]),4)
        finally:h.close()
    def test_one_card_no_survivor(self):
        h,s=mk(1)
        try:
            j=h.submit("a","matmul",P,"only");b=h.claim("0",s["0"],"1")
            f=h.hardware_event("observer","lost","node","node0","node_unreachable","fixture")
            self.assertEqual(h.get("a",j)["status"],"queued");self.assertEqual(h.summary()["workers"][0]["capacity_bytes"],0)
            h.clear_fault(f["id"],"hardware repaired",True,"ops");h.recover_worker("0","old process stopped",True,"ops")
            new=str(uuid.uuid4());h.register("0",new,uid(0),sample(uid(0)));b2=h.claim("0",new,"2")
            done(h,"0",new,b2);self.assertEqual(h.get("a",j)["status"],"succeeded")
        finally:h.close()
    def test_observer_snapshot_parser(self):
        m={"node":"node0","observation_id":"event1","meminfo":"MemTotal: 100000 kB\nMemAvailable: 2000 kB","edac_ue_previous":0,"edac_ue_current":1,"gpus":[{"uuid":uid(0),"xid":79,"new_event":True,"dbe_previous":1,"dbe_current":2}],"power_state":"On","power_supplies":[{"Status":{"Health":"Warning"}}]}
        codes={e["code"] for e in normalize(m)}
        self.assertTrue({"host_memory_pressure","host_memory_uncorrectable","gpu_xid_critical","gpu_ecc_uncorrectable","psu_redundancy_lost"}<=codes)
        self.assertEqual(normalize(m),normalize(m))
class Range(unittest.TestCase):
    def test_all_inventory_counts_1_to_128(self):
        for n in range(1,129):
            nodes=[{"node":"n"+str(i//8),"uuids":[uid(j) for j in range(i,min(i+8,n))]} for i in range(0,n,8)]
            c=generate({"nodes":nodes,"tenants":{}})
            self.assertEqual(len(c["workers"]),n);self.assertEqual(len({x for w in c["workers"].values() for x in w["allowed_uuids"]}),n)
    def test_representative_lease_counts(self):
        for n in (1,2,3,4,7,8,9,16,17,31,32,63,64,127,128):
            h,s=mk(n)
            try:
                jobs=[h.submit("a","matmul",P,str(i)) for i in range(n)]
                leases={k:h.claim(k,s[k],"p") for k in s}
                self.assertEqual(len({b["lease"] for b in leases.values()}),n)
                for k,b in leases.items():done(h,k,s[k],b)
                self.assertEqual(sum(h.get("a",j)["status"]=="succeeded" for j in jobs),n)
            finally:h.close()

class EnterpriseReadiness(unittest.TestCase):
    def test_n_plus_one_and_unknown_domains(self):
        from resilience_plan import plan
        w=[{"backend":"cuda","node":f"n{i//8}","profile":"matmul","rack":f"r{i//32}","power_domain":f"p{i//16}"} for i in range(128)]
        r=plan(w,[{"profile":"matmul","required_slots":128}])[0]["single_domain_failure"]
        self.assertEqual(r["node"]["remaining"],120)
        self.assertEqual(r["rack"]["remaining"],96)
        self.assertEqual(r["power_domain"]["remaining"],112)
        self.assertEqual(r["node"]["extra_slots_at_same_largest_failure"],8)
    def test_reject_wrong_observer_over_http(self):
        import threading,hashlib,urllib.request,urllib.error
        from gateway import create_server
        h,s=mk(2);roles={"observer":("hardware_observer","observer"),"reader":("viewer","audit"),"admin":("admin","admin")}
        tokens={k:"test-long-token-"+k for k in roles}
        p={hashlib.sha256(tokens[k].encode()).digest():r for k,r in roles.items()}
        server=create_server(h,p,"127.0.0.1",0);th=threading.Thread(target=server.serve_forever,daemon=True);th.start()
        url=f"http://127.0.0.1:{server.server_port}"
        def req(role,path,body=None):
            return urllib.request.urlopen(urllib.request.Request(url+path,data=json.dumps(body).encode() if body else None,headers={"Authorization":"Bearer "+tokens[role],"Content-Type":"application/json"}),timeout=4)
        try:
            ev={"event_id":"e","scope":"node","target":"node0","code":"node_unreachable","detail":"fixture"}
            with self.assertRaises(urllib.error.HTTPError) as e:req("reader","/hardware/event",ev)
            self.assertEqual(e.exception.code,403)
            with req("observer","/hardware/event",ev) as r:fid=json.load(r)["id"]
            with self.assertRaises(urllib.error.HTTPError) as e:req("observer","/admin/fault-clear",{"id":fid,"reason":"no","verified":True})
            self.assertEqual(e.exception.code,403)
            with req("reader","/admin/faults") as r:self.assertEqual(json.load(r)[0]["id"],fid)
            with req("admin","/admin/fault-clear",{"id":fid,"reason":"fixture verified","verified":True}) as r:self.assertTrue(json.load(r)["closed"])
        finally:server.shutdown();server.server_close();th.join();h.close()




class ObservationProvenance(unittest.TestCase):
    def sample(self):
        return dict(node="node0", observation_id="stable-1",
                    provenance={"kind":"site-monitor","collector":"approved-dcgm","observed_at":1000},
                    gpus=[{"uuid":uid(0),"xid":79,"new_event":True}])

    def test_live_freshness_and_stable_provenance(self):
        x=self.sample()
        a=normalize(x,require_live=True,now=1000)
        self.assertEqual(a,normalize(x,require_live=True,now=1300))
        self.assertIn("site-monitor(self-reported)",a[0]["detail"])
        self.assertIn("observed_at_unix=1000",a[0]["detail"])
        for now in (969,1301):
            with self.assertRaises(ValueError):normalize(x,require_live=True,now=now)
        x["provenance"]["kind"]="fixture"
        self.assertIn("fixture",normalize(x)[0]["detail"])
        with self.assertRaises(ValueError):normalize(x,require_live=True,now=1000)
        del x["provenance"]
        self.assertIn("legacy-unverified",normalize(x)[0]["detail"])
        with self.assertRaises(ValueError):normalize(x,require_live=True,now=1000)

    def test_reject_ambiguous_malformed_and_excess_rows(self):
        base=self.sample()
        cases=[
            {"gpus":base["gpus"]*2}, {"gpus":base["gpus"]*129},
            {"gpus":[{"uuid":"GPU-bad"}]}, {"gpus":[{"uuid":uid(0),"xid":"79","new_event":True}]},
            {"gpus":[{"uuid":uid(0),"temperature_c":float("nan")}]},
            {"gpus":[{"uuid":uid(0),"temperature_c":99,"warning_threshold_c":False}]},
            {"gpus":[{"uuid":uid(0),"dbe_current":1}]},
            {"edac_ue_current":3,"edac_ue_previous":True}, {"node_unreachable":1},
            {"power_supplies":[{"Status": {"Health":"Warning"}}]*65},
            {"power_supplies":[{"Status":{"Health":"Warning"}},{"Status":{"Health":"garbage"}}],"power_state":"On"},
            {"meminfo":"MemTotal: 10 kB\nMemAvailable: 1 kB\nMemAvailable: 2 kB"},
            {"unexpected":1}, {"node":"a\nb"},
        ]
        for change in cases:
            with self.subTest(change=change):
                with self.assertRaises(ValueError):normalize(dict(base,**change))

    def test_counter_reset_and_old_xid_not_false_positive(self):
        x=self.sample()
        x["gpus"]=[{"uuid":uid(0),"xid":79,"new_event":False,"dbe_previous":5,"dbe_current":0,"temperature_c":84}]
        self.assertEqual(normalize(x),[])

    def test_snapshot_reader_bound_and_duplicate_keys(self):
        from hardware_observer import load_snapshot,MAX_SNAPSHOT_BYTES
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp:
            file=Path(tmp)/"one.json"
            for payload in (b'{"node":"x","node":"y"}', b'{"value": NaN}', b' '* (MAX_SNAPSHOT_BYTES+1)):
                file.write_bytes(payload)
                with self.assertRaises(ValueError):load_snapshot(file)
            file.write_text(json.dumps(self.sample()))
            self.assertEqual(load_snapshot(file),self.sample())

    def test_invalid_submission_cannot_reach_network(self):
        from hardware_observer import submit
        from unittest.mock import patch
        x=self.sample()
        with patch("hardware_observer.urllib.request.build_opener") as opener:
            with self.assertRaises(ValueError):submit("https://example.invalid","fixture-token",x)
            x["provenance"]["kind"]="fixture"
            with self.assertRaises(ValueError):submit("https://example.invalid","fixture-token",x)
            opener.assert_not_called()


class FaultRecoverySessionFence(unittest.TestCase):
    def test_legacy_quarantine_release_preserves_session(self):
        h,s=mk(1)
        try:
            # Existing quarantine from versions that did not tombstone sessions.
            with h.tx():h.db.execute("UPDATE peers SET state='quarantined' WHERE id='0'")
            h.recover_worker("0","verified old process stopped",True,"operator")
            with self.assertRaises(BrokerError):h.register("0",s["0"],uid(0),sample(uid(0)))
            h.register("0",str(uuid.uuid4()),uid(0),sample(uid(0)))
        finally:h.close()

    @unittest.skipUnless(os.environ.get("GPU_FABRIC_TEST_PG_DSN"),"disposable PostgreSQL fixture not configured")
    def test_actual_pg_two_http_hubs_fault_recovery_and_exact_cost(self):
        import hashlib,time,threading,urllib.request,urllib.error
        from gateway import create_server
        from test_pg_real_extended import isolated
        with isolated(os.environ["GPU_FABRIC_TEST_PG_DSN"]) as dsn:
            tenants={t:Policy(1,50,1000000,10000,("matmul",),max_running=50,wait_seconds=300) for t in ("a","b")}
            # CPU reference results, synthetic GPU identities/telemetry and
            # rate, logical rack incident; no physical GPU assertion.
            devices={w:uid(i) for i,w in enumerate(("one","two"))}
            workers={w:WorkerPolicy("n"+w,devices[w],"matmul",1000000,1,rate_yuan_hour=3600,backend="cuda",rack="r"+w,power_domain="p"+w) for w in devices}
            observers={"obs":{"node":["none","ntwo"],"rack":["rone","rtwo"],"power_domain":["pone","ptwo"]}}
            roles={k:("tenant",k) for k in tenants}|{w:("worker",w) for w in workers}|{"admin":("admin","admin"),"obs":("hardware_observer","obs")}
            tokens={k:"fixture-long-token-"+k for k in roles}
            principal={hashlib.sha256(tokens[k].encode()).digest():r for k,r in roles.items()}
            servers=[];hubs=[]
            try:
                for _ in range(2):
                    h=Hub("",tenants,workers,pg_dsn=dsn,retry_pure_matmul=1,observers=observers,timeout=60)
                    hubs.append(h);s=create_server(h,principal,"127.0.0.1",0)
                    th=threading.Thread(target=s.serve_forever,daemon=True);th.start();servers.append((s,th))
                def req(index,role,path,data=None,idem=None,code=200):
                    headers={"Authorization":"Bearer "+tokens[role],"Content-Type":"application/json"}
                    if idem is not None:headers["Idempotency-Key"]=idem
                    r=urllib.request.Request(f"http://127.0.0.1:{servers[index][0].server_port}"+path,data=json.dumps(data).encode() if data is not None else None,headers=headers)
                    try:
                        with urllib.request.urlopen(r,timeout=5) as reply:status=reply.status;body=json.load(reply)
                    except urllib.error.HTTPError as e:status=e.code;body=json.load(e)
                    self.assertEqual(status,code,(path,body));return body
                sess={w:str(uuid.uuid4()) for w in workers}
                def register(i,w,session,code=200):return req(i,w,"/worker/register",{"session":session,"physical_id":devices[w],"telemetry":sample(devices[w])},code=code)
                for w in sess:register(0,w,sess[w])
                j=req(0,"a","/v1/jobs",{"profile":"matmul","payload":P},idem="same-key",code=202)["id"]
                self.assertEqual(req(1,"a","/v1/jobs",{"profile":"matmul","payload":P},idem="same-key",code=202)["id"],j)
                old=req(0,"one","/worker/claim",{"session":sess["one"],"poll_id":"initial"})
                self.assertEqual([x["id"] for x in old["jobs"]],[j])
                event={"event_id":"rack-1","scope":"rack","target":"rone","code":"rack_network_down","detail":"synthetic authorized rack input"}
                incident=req(1,"obs","/hardware/event",event);self.assertEqual(incident["affected_slots"],1)
                self.assertTrue(req(0,"obs","/hardware/event",event)["duplicate"])
                outcome={"id":j,"status":"succeeded","result":CPUBackend().batch([P])[0]}
                old_receipt={"session":sess["one"],"lease":old["lease"],"outcomes":[outcome],"elapsed":.1}
                req(0,"one","/worker/finish",old_receipt,code=400)
                recovered=req(1,"two","/worker/claim",{"session":sess["two"],"poll_id":"retry"})
                self.assertEqual([x["id"] for x in recovered["jobs"]],[j])
                time.sleep(.15)
                receipt={"session":sess["two"],"lease":recovered["lease"],"outcomes":[outcome],"elapsed":.1}
                self.assertFalse(req(0,"two","/worker/finish",receipt)["duplicate"])
                self.assertTrue(req(1,"two","/worker/finish",receipt)["duplicate"])
                req(1,"admin","/admin/recover-worker",{"worker":"one","reason":"inspect","old_process_stopped":True},code=400)
                req(0,"admin","/admin/fault-clear",{"id":incident["id"],"reason":"lab inspected","verified":True})
                req(1,"admin","/admin/recover-worker",{"worker":"one","reason":"old process stopped fixture","old_process_stopped":True})
                # Retry exact old registration on both Hub entrypoints even after release.
                register(0,"one",sess["one"],code=400);register(1,"one",sess["one"],code=400)
                req(0,"one","/worker/claim",{"session":sess["one"],"poll_id":"stale"},code=400)
                req(1,"one","/worker/finish",old_receipt,code=400)
                fresh=str(uuid.uuid4());register(0,"one",fresh)
                register(1,"one",sess["one"],code=400)
                job=req(1,"a","/v1/jobs/"+j)
                self.assertEqual(job["status"],"succeeded");self.assertEqual(job["result"],[[6]])
                self.assertEqual(job["attempts"],2);self.assertEqual(job["lost_attempts"],1)
                self.assertAlmostEqual(job["seconds"],.1);self.assertAlmostEqual(job["cost"],.1)
                usage=req(0,"a","/v1/usage")["today"];self.assertEqual(len(usage),1)
                self.assertEqual(usage[0]["n"],1);self.assertEqual(usage[0]["unknown_attempts"],1)
                self.assertAlmostEqual(usage[0]["seconds"],.1);self.assertAlmostEqual(usage[0]["cost_yuan"],.1)
                req(0,"b","/v1/jobs/"+j,code=404)
                self.assertNotEqual(req(1,"b","/v1/jobs",{"profile":"matmul","payload":P},idem="same-key",code=202)["id"],j)
                with hubs[0].tx():
                    self.assertEqual(hubs[0].db.execute("SELECT COUNT(*) FROM worker_departures WHERE worker=? AND session=?",("one",sess["one"])).fetchone()[0],1)
            finally:
                for s,th in servers:s.shutdown();s.server_close();th.join()
                for h in hubs:h.close()

if __name__=="__main__":unittest.main()

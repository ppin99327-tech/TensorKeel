import copy,hashlib,http.server,json,subprocess,sys,threading,time,unittest
from unittest.mock import patch
from benchmark_serving import run,compare,fixture_run,fixture_profile,validate,PROFILES,workload
class Fixture(http.server.BaseHTTPRequestHandler):
    mode="ok";requests=[]
    def log_message(self,*a):pass
    def do_POST(self):
        obj=json.loads(self.rfile.read(int(self.headers["Content-Length"])));Fixture.requests.append(obj)
        if Fixture.mode=="error":self.send_error(429);return
        if Fixture.mode=="dedup":self.send_error(409);return
        rid="same" if Fixture.mode=="duplicate" else self.headers["Idempotency-Key"]
        def event(**v):return ("data: "+json.dumps({"id":rid,"model":"fixture",**v})+"\n\n").encode()
        frames=[event(choices=[{"index":0,"text":"A"}]),event(choices=[{"index":0,"text":"B"}]),event(choices=[{"index":0,"text":"","finish_reason":"stop"}]),event(choices=[],usage={"prompt_tokens":7,"completion_tokens":2,"total_tokens":9})]
        if Fixture.mode!="partial":frames.append(b"data: [DONE]\n\n")
        self.send_response(200);self.send_header("Content-Type","text/event-stream");self.send_header("Content-Length",str(sum(map(len,frames))));self.end_headers()
        try:
            for i,frame in enumerate(frames):
                if Fixture.mode=="slow":time.sleep(.2)
                self.wfile.write(frame);self.wfile.flush();time.sleep(.05 if i==0 else .015)
        except OSError:pass

class Bench(unittest.TestCase):
    def setUp(self):
        Fixture.mode="ok";Fixture.requests=[]
        self.s=http.server.ThreadingHTTPServer(("127.0.0.1",0),Fixture)
        self.t=threading.Thread(target=self.s.serve_forever,daemon=True);self.t.start()
        self.addCleanup(self.s.server_close);self.addCleanup(self.t.join);self.addCleanup(self.s.shutdown)
        self.cfg={"schema":"gf-serving-benchmark-v1","scenario_gpu_count":1,"model":"fixture","model_artifact_sha256":"a"*64,"tokenizer_sha256":"b"*64,"runtime_label":"fixture","runtime_review_sha256":"c"*64,"hardware_review_sha256":"d"*64,"environment_review_sha256":"e"*64,"cache_state":"cold",
             "endpoint":f"http://127.0.0.1:{self.s.server_port}","token_env":"GF_BENCH_TOKEN","ca_file":None,"requests":4,"concurrency":4,"offered_rps":8,"per_request_deadline_s":5,"global_deadline_s":10,"slo":{"e2e_s":5,"ttft_s":5,"tpot_s":5,"attainment_fraction":1},"hourly_total_usd":2.5}
    def benchmark(self):return run(self.cfg,"fixture-secret",fixture=True)
    def test_real_sse_usage_ttft_tpot_cost_and_guard(self):
        a=self.benchmark()
        # This is a bounded success-path protocol test, not an overload
        # test: all four offered requests fit distinct client slots. For
        # diagnostics always retain actual loss counts in assertion output.
        self.assertTrue(a["complete"],a["results"]);self.assertEqual(a["confirmed_output_tokens"],8)
        self.assertEqual(a["results"],{"succeeded":4})
        self.assertEqual(a["client_ttft"]["samples"],4)
        samples=a["client_tpot_estimate"]["samples"]
        self.assertLessEqual(samples,4)
        if samples:self.assertGreater(a["client_tpot_estimate"]["p50_s"],0)
        else:self.assertIsNone(a["client_tpot_estimate"]["p50_s"])
        # OS scheduling can coalesce separate real TCP writes; missing TPOT
        # is honest and must NOT count as a confirmed good SLO sample.
        self.assertLessEqual(a["slo"]["confirmed_good"],samples)
        if samples<4:self.assertFalse(a["slo"]["met"])
        self.assertAlmostEqual(a["cost"]["elapsed_allocation_cost_usd"],2.5*a["elapsed_s"]/3600)
        self.assertNotIn("fixture-secret",json.dumps(a));self.assertNotIn(self.cfg["endpoint"],json.dumps(a));self.assertNotIn("Synthetic scheduling",json.dumps(a))
        self.cfg["runtime_label"]="comparison";b=self.benchmark()
        self.assertTrue(b["complete"],b["results"])
        # On real sockets the strict guard must reject coalesced/missing
        # observations; a positive guard is tested separately below using
        # a deterministic report fixture, not invented measured timings.
        guard_expected=all(r["client_tpot_estimate"]["samples"]==4 and r["slo"]["met"] for r in (a,b))
        self.assertEqual(compare(a,b)["guard_passed"],guard_expected)
        self.cfg["offered_rps"]=12
        with self.assertRaises(ValueError):compare(a,self.benchmark())
    def test_loss_duplicates_missing_sse_and_deadline(self):
        base=self.benchmark()
        for mode,status in (("error","http_429"),("dedup","deduplicated"),("partial","transport_or_invalid_stream"),("duplicate","duplicate_receipt")):
            Fixture.mode=mode;r=self.benchmark()
            self.assertIn(status,r["results"]);self.assertFalse(r["complete"]);self.assertFalse(compare(base,r)["guard_passed"])
        Fixture.mode="slow";self.cfg.update(offered_rps=50,per_request_deadline_s=.2,slo={"e2e_s":.2,"ttft_s":.2,"tpot_s":.2,"attainment_fraction":1},concurrency=1)
        r=self.benchmark();self.assertIn("deadline_unconfirmed",r["results"]);self.assertIn("local_offer_dropped",r["results"])
    def test_strict_comparison_complete_and_coalesced_usage(self):
        # An explicit unit-test response supplies both text events in one
        # read. The production parser must retain successful usage without
        # fabricating a timed token interval; the comparison guard fails.
        class Response:
            status=200;fp=None
            def getheader(self,name):return "text/event-stream"
            def __init__(self,key):
                def event(**v):return ("data: "+json.dumps({"id":key,"model":"fixture",**v})+"\n\n").encode()
                self.raw=b"".join((event(choices=[{"index":0,"text":"A"}]),event(choices=[{"index":0,"text":"B"}]),
                    event(choices=[{"index":0,"text":"","finish_reason":"stop"}]),event(choices=[],usage={"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}),b"data: [DONE]\n\n"))
            def read1(self,n):raw,self.raw=self.raw,b"";return raw
        class Connection:
            sock=None
            def __init__(self,*a,**kw):pass
            def request(self,method,path,body,headers):self.key=headers["Idempotency-Key"]
            def getresponse(self):return Response(self.key)
            def close(self):pass
        with patch("benchmark_serving.http.client.HTTPConnection",Connection):coalesced=self.benchmark()
        self.assertTrue(coalesced["complete"],coalesced["results"])
        self.assertEqual(coalesced["confirmed_output_tokens"],8)
        self.assertEqual(coalesced["client_tpot_estimate"]["samples"],0)
        self.assertIsNone(coalesced["client_tpot_estimate"]["p95_s"])
        self.assertEqual(coalesced["slo"]["confirmed_good"],0)
        self.assertFalse(coalesced["slo"]["met"])
        self.assertFalse(compare(coalesced,coalesced)["guard_passed"])
        # Pure comparator input, explicitly synthetic (no measured timing
        # is altered or reported as real), to exercise the positive branch
        # independently of nondeterministic TCP delivery.
        known=copy.deepcopy(coalesced)
        known["client_tpot_estimate"]={"samples":4,"p50_s":.01,"p95_s":.02,"p99_s":.02}
        known["slo"]={**known["slo"],"confirmed_good":4,"offered_attainment":1.0,"met":True}
        self.assertTrue(compare(known,known)["guard_passed"])
        changed=copy.deepcopy(known);changed["confirmed_output_tokens"]+=1
        self.assertFalse(compare(known,changed)["guard_passed"])
    def test_guarded_real_mode_and_actual_product_fixture(self):
        with self.assertRaises(ValueError):validate(self.cfg)
        p=subprocess.run([sys.executable,"benchmark_serving.py","run","--config","missing.json"],capture_output=True)
        self.assertEqual(p.returncode,1)
        self.assertEqual(set(PROFILES),{1,2,8,128})
        self.assertEqual(fixture_profile(128),(256,6,16));self.assertEqual(fixture_profile(128,"stress"),(256,32,64))
        report=fixture_run(1)
        self.assertEqual(report["fixture_load"],"admitted");self.assertEqual(report["scope"],"LOCAL_CPU_SYNTHETIC_HTTP_NOT_GPU");self.assertFalse(report["hardware_attested"]);self.assertTrue(report["complete"])
        self.assertEqual(report["confirmed_output_tokens"],24);self.assertEqual(report["client_ttft"]["samples"],12)
        with self.assertRaises(ValueError):fixture_run(1,"invalid")

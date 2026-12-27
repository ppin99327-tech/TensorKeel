import http.server,json,threading,unittest,uuid
from benchmark_live import run, result_metrics, workload, origin, slo_summary

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def reply(self,body,status=200):
        raw=json.dumps(body).encode();self.send_response(status);self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
    def do_POST(self):
        if self.headers.get("Authorization")!="Bearer fixture" or not self.headers.get("Idempotency-Key"):return self.reply({},401)
        j=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if j["profile"]!="llm" or not j["payload"]["stream"]:return self.reply({},400)
        self.reply({"id":uuid.uuid4().hex},202)
    def do_GET(self):
        if self.headers.get("Authorization")!="Bearer fixture":return self.reply({},401)
        self.reply({"id":self.path.rsplit("/",1)[1],"status":"succeeded","created":1.0,"started":1.2,
                    "result":{"text":"synthetic","usage":{"completion_tokens":8},"timing":{"ttft_s":.01,"wall_s":.03}}})

class Client(unittest.TestCase):
    def test_real_loopback_fixture_and_aggregate(self):
        s=http.server.ThreadingHTTPServer(("127.0.0.1",0),Handler)
        t=threading.Thread(target=s.serve_forever,daemon=True);t.start()
        self.addCleanup(s.server_close);self.addCleanup(t.join);self.addCleanup(s.shutdown)
        url=f"http://127.0.0.1:{s.server_port}"
        r=run(url,"fixture","llm",jobs=8,concurrency=4,deadline_s=3,poll_s=.05,fixture=True,slo_e2e_s=3,slo_engine_ttft_s=.02)
        self.assertTrue(r["complete"]);self.assertEqual(r["completion_token_samples"],8)
        self.assertEqual(r["reported_engine_ttft"]["samples"],8);self.assertFalse(r["hardware_attested"])
        self.assertEqual(r["scope"],"LOCAL_HTTP_FIXTURE_NOT_GPU")
        self.assertEqual(r["slo_goodput"]["confirmed_good_requests"],8)
        e=run(url,"wrong","llm",jobs=2,concurrency=2,deadline_s=3,fixture=True)
        self.assertFalse(e["complete"]);self.assertEqual(e["results"],{"http_401":2})
    def test_default_tls_and_usage_validation(self):
        with self.assertRaises(ValueError):origin("http://127.0.0.1:80",False)
        with self.assertRaises(ValueError):origin("https://user:pass@example.invalid",False)
        self.assertEqual(result_metrics({"text":"x","usage":{"completion_tokens":1000},"timing":{"ttft_s":8,"wall_s":1}},32),(None,None))
        self.assertEqual(workload(12),workload(12))

    def test_goodput_counts_all_offered_and_missing_metric(self):
        data=[{"status":"succeeded","e2e":1,"engine_ttft":.1},{"status":"succeeded","e2e":3,"engine_ttft":None},
              {"status":"succeeded","e2e":1,"engine_ttft":None},{"status":"http_429"},{"status":"deadline_unconfirmed"}]
        r=slo_summary(data,2,2,.5)
        self.assertEqual(r["confirmed_good_requests"],1)
        self.assertEqual(r["known_latency_misses"],1)
        self.assertEqual(r["successful_but_missing_required_metric"],1)
        self.assertEqual(r["unsuccessful_or_not_started"],2)
        self.assertEqual(r["confirmed_attainment_fraction"],.2)
        self.assertEqual(r["attainment_upper_bound"],.4)
        self.assertEqual(r["confirmed_request_goodput_per_s"],.5)
        self.assertIsNone(r["exact_request_goodput_per_s"])
        self.assertIsNone(slo_summary(data,2))

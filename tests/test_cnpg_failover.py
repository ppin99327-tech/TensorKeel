import json
import os
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import urllib.error
from unittest.mock import patch
import ci_cnpg_failover as candidate

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def reply(self,status,data):
        raw=json.dumps(data).encode()
        try:
            self.send_response(status);self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
        except (BrokenPipeError,ConnectionResetError):pass
    def do_GET(self):
        if self.path=="/readyz":
            self.reply(200,{"ready":True});return
        mode=self.server.modes.pop(0) if self.server.modes else "ok"
        if mode=="slow":time.sleep(5.2)
        if mode=="temporary":self.reply(503,{"error":"temporarily unavailable"});return
        if mode=="missing":self.reply(404,{"error":"not found"});return
        self.reply(200,{"id":"job-id","status":"queued" if mode=="regressed" else "succeeded","result":[[99 if mode=="incorrect" else 21]]})
    def do_POST(self):
        payload=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.received.append((self.headers["Idempotency-Key"],payload))
        self.reply(200,{"id":self.server.replay_id})

class Tests(unittest.TestCase):
    def setUp(self):
        self.server=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.server.modes=[];self.server.received=[];self.server.replay_id="job-id"
        self.port=self.server.server_address[1]
        self.worker=threading.Thread(target=self.server.serve_forever,daemon=True);self.worker.start()
        self.env=patch.dict(os.environ,{"RESEARCH_TOKEN":"fixture"});self.env.start()
        self.jobs={"before-failure-7":("job-id",7)}
    def tearDown(self):
        self.server.shutdown();self.server.server_close();self.worker.join();self.env.stop()
    def test_one_shot_timeout_after_ready(self):
        self.server.modes=["slow"]
        self.assertIs(candidate.call(self.port,"/readyz")["ready"],True)
        with self.assertRaises(TimeoutError):candidate.get_job(self.port,"job-id",7)
    def test_candidate_recovers_after_same_timeout_and_503(self):
        self.server.modes=["slow","temporary","ok"]
        self.assertIs(candidate.call(self.port,"/readyz")["ready"],True)
        r=candidate.verify_committed(self.port,self.jobs,seconds=15)
        self.assertEqual(r["observations"][0]["temporary_failures"],{"TimeoutError":1,"HTTP_503":1})
        self.assertEqual(self.server.received,[("before-failure-7",{"profile":"matmul","payload":{"op":"matmul","a":[[7]],"b":[[3]]}})])
    def test_missing_and_wrong_results_are_not_retried(self):
        for mode,exc in [("missing",urllib.error.HTTPError),("incorrect",AssertionError),("regressed",AssertionError)]:
            self.server.modes=[mode]
            with self.assertRaises(exc):candidate.verify_committed(self.port,self.jobs,seconds=3)
        self.assertFalse(self.server.received)
    def test_changed_id_is_not_retried(self):
        self.server.replay_id="different"
        with self.assertRaises(AssertionError):candidate.verify_committed(self.port,self.jobs,seconds=3)
        self.assertEqual(len(self.server.received),1)
    def test_fixed_deadline(self):
        self.server.modes=["temporary"]*10
        with self.assertRaisesRegex(RuntimeError,"receipt deadline"):
            candidate.verify_committed(self.port,self.jobs,seconds=0.3)
        self.assertFalse(self.server.received)
if __name__=="__main__":unittest.main()

import errno,ssl,time,threading,unittest,urllib.error
from unittest.mock import Mock
from broker import CPUBackend
from worker import Worker

class WorkerStartup(unittest.TestCase):
    def worker(self):
        return Worker(Mock(),CPUBackend(),"demo-cpu-test")
    def test_retry_same_session_after_temporary_transport_failures(self):
        w=self.worker()
        w.c.post.side_effect=[OSError(errno.ECONNREFUSED,"refused"),OSError("temporary gateway unavailable"),{"state":"ready"}]
        self.assertTrue(w.wait_for_registration(timeout=3))
        self.assertEqual(w.c.post.call_count,3)
        self.assertEqual({c.args[1]["session"] for c in w.c.post.call_args_list},{w.session})
        self.assertEqual({c.args[0] for c in w.c.post.call_args_list},{"/worker/register"})
    def test_permanent_http_and_cert_fail_closed(self):
        for error in (urllib.error.HTTPError("https://test",401,"unauthorized",{},None),urllib.error.HTTPError("https://test",400,"stale session",{},None),ssl.SSLCertVerificationError("untrusted"),urllib.error.URLError(ssl.SSLCertVerificationError("untrusted"))):
            with self.subTest(error=type(error)):
                w=self.worker();w.c.post.side_effect=error
                with self.assertRaises(type(error)):w.wait_for_registration(timeout=3)
                self.assertEqual(w.c.post.call_count,1)
    def test_timeout_does_not_claim(self):
        w=self.worker();w.c.post.side_effect=OSError(errno.ECONNREFUSED,"refused")
        with self.assertRaisesRegex(RuntimeError,"startup registration deadline"):w.wait_for_registration(timeout=.1)
        self.assertEqual({c.args[0] for c in w.c.post.call_args_list},{"/worker/register"})
    def test_sigterm_stops_wait_without_exit_error_or_claim(self):
        w=self.worker();entered=threading.Event()
        def fail(*_):
            entered.set();raise OSError(errno.ECONNREFUSED,"refused")
        w.c.post.side_effect=fail
        t=threading.Thread(target=w.loop);t.start()
        try:
            self.assertTrue(entered.wait(2));w.request_stop();t.join(1);self.assertFalse(t.is_alive())
            self.assertEqual({c.args[0] for c in w.c.post.call_args_list},{"/worker/register"})
        finally:w.request_stop();t.join(1)

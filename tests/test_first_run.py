"""Exercise the public quickstart entry points through actual local HTTP."""
import json,os,queue,re,subprocess,sys,tempfile,threading,time,unittest,urllib.error,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
OPENER=urllib.request.build_opener(urllib.request.ProxyHandler({}))

def read_line(p):
    q=queue.Queue()
    thread=threading.Thread(target=lambda:q.put(p.stdout.readline()),daemon=True);thread.start()
    try:return q.get(timeout=30)
    except queue.Empty:raise RuntimeError("local demo did not become ready")

def request(url,path,token=None,payload=None,idem=None):
    headers={"Authorization":"Bearer "+token} if token else {}
    if payload is not None:headers["Content-Type"]="application/json"
    if idem:headers["Idempotency-Key"]=idem
    req=urllib.request.Request(url+path,data=json.dumps(payload).encode() if payload is not None else None,headers=headers)
    with OPENER.open(req,timeout=3) as r:return json.load(r)

class FirstRun(unittest.TestCase):
    def process(self,args,cwd):
        p=subprocess.Popen([sys.executable,*map(str,args)],cwd=cwd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        self.addCleanup(self.stop,p)
        return p
    @staticmethod
    def stop(p):
        if p.poll() is None:
            p.terminate()
            try:p.wait(30)
            except subprocess.TimeoutExpired:p.kill();p.wait(5)
        p.stdout.close();p.stderr.close()
    def test_interactive_cpu_lab_real_tenant_receipt_and_cleanup(self):
        with tempfile.TemporaryDirectory() as cwd:
            p=self.process([ROOT/"quickstart.py","--serve"],cwd)
            info=json.loads(read_line(p))
            self.assertEqual(info["mode"],"LOCAL_CPU_LAB_ONLY")
            self.assertTrue(info["url"].startswith("http://127.0.0.1:"))
            self.assertTrue(info["temporary"])
            self.assertEqual(info["initial_result"],[[19,22],[43,50]])
            self.assertGreaterEqual(info["first_verified_receipt_seconds"],0)
            self.assertLess(info["first_verified_receipt_seconds"],60)
            self.assertNotEqual(info["tenant_token"],info["admin_token"])
            url=info["url"];tenant=info["tenant_token"];admin=info["admin_token"]
            self.assertTrue(request(url,"/admin/identity",admin))
            with self.assertRaises(urllib.error.HTTPError) as denied:request(url,"/admin/summary",tenant)
            self.assertEqual(denied.exception.code,403)
            payload={"profile":"matmul","payload":{"op":"matmul","a":[[7]],"b":[[8]]}}
            first=request(url,"/v1/jobs",tenant,payload,"first-user-job")
            self.assertEqual(request(url,"/v1/jobs",tenant,payload,"first-user-job")["id"],first["id"])
            for _ in range(80):
                got=request(url,"/v1/jobs/"+first["id"],tenant)
                if got["status"]=="succeeded":break
                time.sleep(.1)
            self.assertEqual(got["result"],[[56]])
            env={**os.environ,"GF_DEMO_TENANT_TOKEN":tenant}
            sample=subprocess.run([sys.executable,str(ROOT/"examples/cpu_client.py"),"--url",url],env=env,check=True,capture_output=True,text=True,timeout=30)
            self.assertEqual(json.loads(sample.stdout)["result"],[[19,22],[43,50]])
            p.terminate();self.assertEqual(p.wait(30),0)
            with self.assertRaises(OSError):request(url,"/healthz")
    def test_demo_works_from_other_dir_and_reports_ephemeral_port(self):
        with tempfile.TemporaryDirectory() as cwd:
            p=self.process([ROOT/"demo_console.py","--port","0","--model-slices"],cwd)
            self.assertIn("SIMULATION ONLY",read_line(p))
            line=read_line(p);match=re.search(r"(http://127\.0\.0\.1:[1-9][0-9]*)/.*temporary demo token: (\S+)",line)
            self.assertIsNotNone(match)
            summary=request(match[1],"/admin/summary",match[2])
            self.assertEqual(len(summary["workers"]),1)
            self.assertEqual(summary["workers"][0]["profiles"],["model-a","model-b"])

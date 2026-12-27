"""Optional whole-GPU model-engine + worker supervisor in one trusted container.
No arbitrary remote code, no GPU hooking. Model files must be pre-populated on a read-only mount.
"""
import argparse,os,signal,sys,subprocess,time,urllib.request
from pathlib import Path
def stop_child(child,grace):
    if child is None:return True
    if child.poll() is None:child.terminate()
    try:child.wait(timeout=grace)
    except subprocess.TimeoutExpired:child.kill();child.wait()
    return child.returncode==0
def stop_pair(engine,worker,graceful,worker_grace=390):
    # A clean Worker must finish model requests and send the completion while
    # the local engine is still alive. On engine failure do not claim clean exit.
    if graceful and engine is not None and engine.poll() is None:
        worker_ok=stop_child(worker,worker_grace)
        stop_child(engine,10)
        return worker_ok
    else:
        for child in (worker,engine):
            if child is not None and child.poll() is None:child.terminate()
        for child in (worker,engine):
            if child is not None:
                try:child.wait(timeout=10)
                except subprocess.TimeoutExpired:child.kill();child.wait()
        return False
def main():
    p=argparse.ArgumentParser();p.add_argument("--hub",required=True);p.add_argument("--token-env",required=True);p.add_argument("--model",required=True);p.add_argument("--tokenizer-path",required=True);p.add_argument("--kv-bytes",type=int,required=True);p.add_argument("--max-context",type=int,default=4096);p.add_argument("--private-test-http",action="store_true");p.add_argument("--ca-file");p.add_argument("--model-manifest");p.add_argument("--expected-manifest-sha256");a=p.parse_args()
    if not Path(a.model).is_absolute() or not Path(a.model).is_dir() or not Path(a.tokenizer_path).is_absolute() or not Path(a.tokenizer_path).is_dir():p.error("trusted local model and tokenizer directories required")
    if a.model_manifest or a.expected_manifest_sha256:
        if not a.model_manifest or not a.expected_manifest_sha256:p.error("both model manifest and reviewed SHA256 required")
        from model_manifest import verify
        verify(a.model,a.model_manifest,a.expected_manifest_sha256)
    if not 128<=a.max_context<=16384 or a.kv_bytes<=0:p.error("invalid context or KV estimate")
    # Never permit remote tokenizer/model fetch or trust_remote_code.
    env={**os.environ,"HF_HUB_OFFLINE":"1","TRANSFORMERS_OFFLINE":"1"}
    cmd=[sys.executable,"-m","vllm.entrypoints.openai.api_server","--model",a.model,"--tokenizer",a.tokenizer_path,"--host","127.0.0.1","--port","8000","--max-model-len",str(a.max_context)]
    engine=w=None;stopped=False
    def stop(*_):
        nonlocal stopped
        stopped=True
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    try:
        engine_env=dict(env);engine_env.pop(a.token_env,None)
        engine=subprocess.Popen(cmd,env=engine_env)
        for _ in range(180):
            if stopped or engine.poll() is not None:raise RuntimeError("engine stopped during startup")
            try:
                with urllib.request.urlopen("http://127.0.0.1:8000/health",timeout=1) as r:
                    if r.status==200:break
            except OSError:pass
            time.sleep(1)
        else:raise RuntimeError("engine readiness timeout")
        worker=[sys.executable,str(Path(__file__).with_name("worker.py")),"--hub",a.hub,"--backend","vllm","--token-env",a.token_env,"--model",a.model,"--tokenizer-path",a.tokenizer_path,"--kv-bytes",str(a.kv_bytes),"--max-context",str(a.max_context)]
        if a.private_test_http:worker.append("--private-test-http")
        if a.ca_file:worker.extend(["--ca-file",a.ca_file])
        w=subprocess.Popen(worker,env=env)
        while not stopped:
            if engine.poll() is not None or w.poll() is not None:raise RuntimeError("engine or worker stopped; terminate local pair to preserve fencing")
            time.sleep(.5)
    finally:
        clean=stop_pair(engine,w,graceful=stopped)
        if stopped and w is not None and not clean:raise RuntimeError("Worker graceful departure not confirmed")
if __name__=="__main__":main()

"""Real loopback TLS Prometheus + two independent Hub processes + isolated PG.
Requires official checksum-verified Prometheus binaries and disposable PG DSN.
No real hardware, production credentials, or external network are used.
"""
import argparse,json,os,secrets,socket,ssl,subprocess,sys,tempfile,time,urllib.parse,urllib.request,urllib.error,uuid
from pathlib import Path
from psycopg import connect,sql
from psycopg.conninfo import make_conninfo
ROOT=Path(__file__).resolve().parent
def port():
    with socket.socket() as s:s.bind(("127.0.0.1",0));return s.getsockname()[1]
def run(tool_dir):
    dsn=os.environ["GPU_FABRIC_TEST_PG_DSN"]; schema="gf_monitor_"+uuid.uuid4().hex
    proc=[]; checks=[]
    with connect(dsn,autocommit=True,connect_timeout=5) as c:c.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        with tempfile.TemporaryDirectory() as t:
            t=Path(t);os.chmod(t,0o700)
            conf=json.loads((ROOT/"cluster.example.json").read_text())
            conf["metrics_token_env"]="METRICS_TOKEN"
            conf["hardware_observers"]={"observer":{"token_env":"OBSERVER_TOKEN","scopes":{"node":["demo-node-a"]}}}
            conf["tenants"]["research"]["wait_seconds"]=300
            (t/"conf.json").write_text(json.dumps(conf))
            env={**os.environ,**{n:secrets.token_hex(32) for n in ("ADMIN_TOKEN","METRICS_TOKEN","OBSERVER_TOKEN","RESEARCH_TOKEN","INFERENCE_TOKEN","WORKER_A_TOKEN","WORKER_B_TOKEN")},"LAB_PG":make_conninfo(dsn,options=f"-c search_path={schema}")}
            token=t/"token";token.write_text(env["METRICS_TOKEN"]);token.chmod(0o600)
            cert=t/"cert.pem";key=t/"key.pem"
            subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=localhost","-addext","subjectAltName=IP:127.0.0.1","-keyout",str(key),"-out",str(cert)],check=True,capture_output=True)
            ctx=ssl.create_default_context(cafile=str(cert))
            ports=[port(),port()]; pp=port()
            base=[f"https://127.0.0.1:{p}" for p in ports]
            def request(i,path,role=None,body=None,idem=None):
                headers={}
                if role:headers["Authorization"]="Bearer "+env.get(role,role)
                if body is not None:headers["Content-Type"]="application/json"
                if idem:headers["Idempotency-Key"]=idem
                req=urllib.request.Request(base[i]+path,headers=headers,data=json.dumps(body).encode() if body is not None else None)
                try:
                    with urllib.request.urlopen(req,context=ctx,timeout=4) as r:
                        raw=r.read();return r.status,raw.decode() if path=="/admin/metrics" else json.loads(raw)
                except urllib.error.HTTPError as e:return e.code,e.read().decode()
            def start(cmd,log):
                f=open(t/log,"w");p=subprocess.Popen(cmd,cwd=ROOT,env=env,stdout=f,stderr=f);f.close();proc.append(p);return p
            def wait(fn,label,timeout=30):
                end=time.monotonic()+timeout
                while time.monotonic()<end:
                    try:
                        if fn():checks.append(label);return
                    except (OSError,ValueError,KeyError):pass
                    time.sleep(.4)
                raise RuntimeError("timeout: "+label)
            def stop(p):
                if p.poll() is None:p.terminate()
                try:p.wait(12)
                except subprocess.TimeoutExpired:p.kill();p.wait()
            try:
                hubs=[start([sys.executable,"gateway.py","--config",str(t/"conf.json"),"--postgres-env","LAB_PG","--port",str(p),"--tls-cert",str(cert),"--tls-key",str(key),"--drain-seconds","0"],f"hub{i}.log") for i,p in enumerate(ports)]
                wait(lambda:all(request(i,"/readyz")[0]==200 for i in range(2)),"two_independent_https_hubs_ready")
                for i in range(2):
                    assert request(i,"/admin/metrics")[0]==401 and request(i,"/admin/metrics","invalid")[0]==401
                    assert request(i,"/admin/metrics","RESEARCH_TOKEN")[0]==403
                    assert request(i,"/admin/summary","METRICS_TOKEN")[0]==403
                    assert request(i,"/admin/maintenance","METRICS_TOKEN",{"worker":"worker-a","drained":True,"reason":"denied"})[0]==403
                checks.append("metrics_only_rbac_and_invalid_token_denials_both_hubs")
                sessions=[str(uuid.uuid4()),str(uuid.uuid4())]
                for i,name in enumerate(("WORKER_A_TOKEN","WORKER_B_TOKEN")):
                    assert request(i,"/worker/register",name,{"session":sessions[i],"physical_id":"demo-cpu-"+("a" if i==0 else "b")})[0]==200
                # One registered slot gets an actual lease, then normalized synthetic fault.
                job={"profile":"matmul","payload":{"op":"matmul","a":[[2]],"b":[[3]]}}
                status,j=request(0,"/v1/jobs","RESEARCH_TOKEN",job,"private-idem");assert status==202
                status,claim=request(0,"/worker/claim","WORKER_A_TOKEN",{"session":sessions[0],"poll_id":"lease-1"});assert status==200 and claim["jobs"]
                status,incident=request(1,"/hardware/event","OBSERVER_TOKEN",{"event_id":"fixture-event","scope":"node","target":"demo-node-a","code":"node_unreachable","detail":"private-fault-detail"});assert status==200
                status,j2=request(0,"/v1/jobs","RESEARCH_TOKEN",job,"private-idem-2");assert status==202
                secret_values=[*sessions,j["id"],j2["id"],"private-idem","private-fault-detail","research","worker-a",env["METRICS_TOKEN"]]
                for i in range(2):
                    status,raw=request(i,"/admin/metrics","METRICS_TOKEN");assert status==200
                    assert all(x not in raw for x in secret_values)
                    assert "gpu_fabric_critical_faults 1" in raw and "gpu_fabric_queued_jobs 1" in raw and "gpu_fabric_lost_jobs_last_15m 1" in raw
                    (t/f"metrics{i}.txt").write_text(raw)
                checks.append("same_shared_ledger_gauges_both_replicas_no_identifiers")
                # Use production example with local CA and isolated targets.
                rules=ROOT/"deploy/monitoring/gpu-fabric.rules.yml"
                cfg=t/"prometheus.yml";cfg.write_text(f"""global:
  scrape_interval: 2s
  evaluation_interval: 2s
rule_files: [{rules}]
scrape_configs:
  - job_name: gpu-fabric
    scheme: https
    metrics_path: /admin/metrics
    scrape_timeout: 2s
    follow_redirects: false
    authorization:
      type: Bearer
      credentials_file: {token}
    tls_config:
      ca_file: {cert}
      min_version: TLS12
    static_configs:
      - targets: ['127.0.0.1:{ports[0]}', '127.0.0.1:{ports[1]}']
        labels: {{cluster: lab}}
""")
                subprocess.run([str(tool_dir/"promtool"),"check","config",str(cfg)],check=True,capture_output=True)
                prom=start([str(tool_dir/"prometheus"),"--config.file="+str(cfg),"--storage.tsdb.path="+str(t/"tsdb"),"--web.listen-address=127.0.0.1:"+str(pp)],"prometheus.log")
                def query(q):
                    with urllib.request.urlopen(f"http://127.0.0.1:{pp}/api/v1/query?"+urllib.parse.urlencode({"query":q}),timeout=3) as r:
                        return json.load(r)["data"]["result"]
                def val(q):
                    result=query(q);return float(result[0]["value"][1]) if len(result)==1 else None
                wait(lambda:val('sum(up{job="gpu-fabric"})')==2,"real_prometheus_authenticated_tls_scrape_both_hubs")
                wait(lambda:val("gpu_fabric:cluster_configured_workers")==2 and val("gpu_fabric:cluster_queued_jobs")==1 and val("gpu_fabric:cluster_critical_faults")==1 and val("gpu_fabric:cluster_lost_jobs_last_15m")==1,"actual_recording_rules_deduplicate_two_replicas")
                wait(lambda:val('count(ALERTS{alertname="GpuFabricCriticalFault",alertstate="firing"})')==1 and val('count(ALERTS{alertname="GpuFabricUnknownJobs",alertstate="firing"})')==1,"actual_critical_and_unknown_alerts_fire_once")
                # Wrong token: Prometheus gets unsuccessful scrapes, shared records absent
                # after staleness propagates. File update reflects actual bearer rotation.
                wrong=t/"new-token";wrong.write_text("invalid");wrong.chmod(0o600);wrong.replace(token)
                wait(lambda:val('sum(up{job="gpu-fabric"})')==0 and val("gpu_fabric:cluster_queued_jobs") is None,"wrong_scrape_credential_excludes_stale_gauges")
                good=t/"new-token";good.write_text(env["METRICS_TOKEN"]);good.chmod(0o600);good.replace(token)
                wait(lambda:val('sum(up{job="gpu-fabric"})')==2 and val("gpu_fabric:cluster_queued_jobs")==1,"credential_restored_without_prometheus_restart")
                stop(hubs[0])
                wait(lambda:val('sum(up{job="gpu-fabric"})')==1 and val("gpu_fabric:cluster_configured_workers")==2 and val("gpu_fabric:cluster_queued_jobs")==1,"one_hub_down_survivor_reports_exact_shared_gauges")
                assert prom.poll() is None and hubs[1].poll() is None
            finally:
                for p in reversed(proc):stop(p)
    finally:
        with connect(dsn,autocommit=True,connect_timeout=5) as c:c.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
    return {"scope":"real Prometheus TLS scrape, 2 independent Hub processes, real PG; synthetic normalized node incident; not physical GPU","checks":checks,"passed":len(checks)}
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--confirm-disposable-pg",action="store_true",required=True);p.add_argument("--tool-dir",type=Path,required=True);a=p.parse_args()
    print(json.dumps(run(a.tool_dir.resolve()),indent=2))

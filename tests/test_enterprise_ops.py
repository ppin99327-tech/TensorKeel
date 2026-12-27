"""Actual CLI and local Hub observations; no GPU execution or external services."""
import copy,hashlib,json,os,subprocess,sys,tempfile,unittest,zipfile
from pathlib import Path
from enterprise_ops import *
from test_ops_capacity import history,worker,NOW

ROOT=Path(__file__).resolve().parents[1];NOW=(NOW//86400)*86400+3600

def summary():
    a=worker(1);a.update(node='private-node-10.0.0.2',rack='private-rack',power_domain='private-power',profile='private-model',physical_id='GPU-private',telemetry={'prompt':'SECRET_PROMPT','serial':'SECRET_SERIAL'})
    b=worker(2);b.update(node='private-node-10.0.0.3',rack='private-rack-2',power_domain='private-power-2',profile='private-model')
    return {'workers':[a,b],'queues':[{'profile':'private-model','queued':14,'oldest_wait_s':5}],'tenants':[{'tenant':'private-tenant','token':'SECRET_TOKEN'}],'control_plane':{'database':{'mode':'sqlite','dsn':'postgres://SECRET@10.0.0.1'}}}

def rows(n=15):return [{'node':'__cluster__','ts':NOW-60*(n-i-1),'slots':2,'online':2,'available':2,'queued':i} for i in range(n)]

def serving(count=30,truncated=False):
    recent=[{'id':f'receipt-{i}','tenant':'private-tenant','model':'private-model','state':'succeeded','created':NOW-840+i*28,'updated':NOW-839+i*28,'input_tokens':10,'output_tokens':5,'charged':15,'wall':1.2,'ttft':.2,'tpot':.03,'code':'SECRET_PROMPT','endpoint':'https://10.0.0.1/private'} for i in range(count)]
    return {'enabled':True,'replicas':[{'id':'private-replica','model':'private-model','healthy':True,'local_inflight':1,'endpoint':'https://PRIVATE_SECRET@10.0.0.1'}], 'usage':{'day':int(NOW//86400),'aggregates':[{'tenant':'private-tenant','model':'private-model','state':'succeeded','requests':count+int(truncated),'charged':count*15,'input_tokens':count*10,'output_tokens':count*5}],'recent':recent},'api_key':'SECRET_TOKEN'}

def scenario(**changes):
    return {'pool':'static','profile':'private-model','demand_per_minute':100,'sla_p90_seconds':5,'reserve_fraction':.2,'benchmark':{'profile':'private-model','scope':'operator_measured','sample_count':30,'observed_at':NOW,'per_unit_per_minute':50,'p90_seconds':2},'price':{'currency':'USD','per_unit_hour':2,'billable_hours':10},**changes}

class Capacity(unittest.TestCase):
    def test_static_forecast_quality_and_explicit_capacity_sla_cost(self):
        p=planning_overview(summary(),rows(),serving(),scenario(),NOW)
        self.assertEqual(p['static']['configured_workers'],2);self.assertEqual(p['static']['queue_forecast']['queue_15m'],29);self.assertEqual(p['static_queue_forecast_quality']['holdout_mae_jobs'],0)
        a=p['scenario'];self.assertEqual(a['required_operating_units'],3);self.assertEqual(a['current_shortfall_units'],1);self.assertEqual(a['failure_domains']['node']['survivors'],1);self.assertEqual(a['failure_domains']['rack']['shortfall'],2);self.assertIsNone(a['physical_gpu_count_recommended']);self.assertEqual(a['cost']['scenario_unit_cost'],60)
        self.assertEqual(p['serving']['observed_requests_per_minute'],2);self.assertEqual(p['serving']['recent_p90_wall_seconds'],1.2)
        for b in ({'sample_count':2},{'observed_at':NOW-8*86400},{'p90_seconds':9}):
            sc=scenario();sc['benchmark'].update(b);self.assertIsNone(planning_overview(summary(),rows(),None,sc,NOW)['scenario']['required_operating_units'])
    def test_serving_units_separate_missing_domains_and_incomplete_history(self):
        sc=scenario(pool='serving');p=planning_overview(summary(),rows(),serving(),sc,NOW);self.assertEqual(p['scenario']['unit'],'serving_replica');self.assertEqual(p['scenario']['configured_units'],1);self.assertIsNone(p['scenario']['failure_domains']['node']['survivors'])
        sc['topology']={'private-replica':{'node':'private-node','rack':'r','power':'p'}};self.assertEqual(planning_overview(summary(),rows(),serving(),sc,NOW)['scenario']['failure_domains']['node']['survivors'],0)
        self.assertIsNone(planning_overview(summary(),rows(),serving(truncated=True),now=NOW)['serving']['observed_requests_per_minute']);self.assertIsNone(planning_overview(summary(),rows(),serving(4),now=NOW)['serving']['next_15m_requests_trend'])
        self.assertIsNone(planning_overview(summary(),rows(3),now=NOW)['static']['queue_forecast']['queue_15m'])
    def test_invalid_scenario_rejected(self):
        for kw in ({'reserve_fraction':1},{'demand_per_minute':True},{'sla_p90_seconds':float('nan')},{'topology':{}},{'price':{'currency':'USD','per_unit_hour':-1,'billable_hours':3}},{'price':{'currency':'bad','per_unit_hour':1,'billable_hours':3}}):
            with self.assertRaises(ValueError):planning_overview(summary(),rows(),serving(),scenario(**kw),NOW)

class Diagnostics(unittest.TestCase):
    def test_bound_redaction_and_private_package(self):
        s=diagnostic_snapshot(summary(),rows(),serving(),NOW);raw=json.dumps(s)
        for forbidden in ('SECRET_TOKEN','SECRET_PROMPT','SECRET_SERIAL','private-node','private-model','private-tenant','private-replica','receipt-','10.0.0.1','postgres://','GPU-private'):
            self.assertNotIn(forbidden,raw)
        self.assertEqual(s['worker_counts']['configured'],2);self.assertEqual(s['serving']['daily_usage_tokens']['input_tokens'],300)
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'diag.zip';result=write_diagnostic(p,s);self.assertEqual(p.stat().st_mode&0o777,0o600)
            with zipfile.ZipFile(p) as z:
                self.assertEqual(set(z.namelist()),{'diagnostic.json','sha256.json'});self.assertEqual(hashlib.sha256(z.read('diagnostic.json')).hexdigest(),result['diagnostic_sha256'])
                self.assertNotIn(b'SECRET',z.read('diagnostic.json'))
            with self.assertRaises(FileExistsError):write_diagnostic(p,s)
            with self.assertRaises(ValueError):write_diagnostic(Path(d)/'invalid.zip',{**s,'tenant':'SECRET'})
            with self.assertRaises(ValueError):write_diagnostic(Path(d)/'invalid.zip',{**s,'database_mode':'postgres://SECRET'})
    def test_real_cli_diagnostic_and_config_migration(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);payloads={'summary':summary(),'history':rows(),'serving':serving()}
            for n,v in payloads.items():(root/(n+'.json')).write_text(json.dumps(v))
            cli=[sys.executable,str(ROOT/'enterprise_ops.py')]
            r=subprocess.run([*cli,'diagnostic','--summary',str(root/'summary.json'),'--history',str(root/'history.json'),'--serving',str(root/'serving.json'),'--now',str(NOW),'--output',str(root/'diag.zip')],capture_output=True,text=True,timeout=5);self.assertEqual(r.returncode,0,r.stderr)
            self.assertTrue((root/'diag.zip').exists());self.assertNotIn('SECRET',r.stdout)
            r=subprocess.run([*cli,'validate-config','--cluster',str(ROOT/'cluster.example.json')],capture_output=True,text=True,timeout=5);self.assertEqual(r.returncode,0);self.assertTrue(json.loads(r.stdout)['passed'])
    def test_config_credential_references_and_migration_fail_closed(self):
        c=json.loads((ROOT/'cluster.example.json').read_text());self.assertTrue(validate_configuration(c)['passed'])
        bad=copy.deepcopy(c);bad['workers']['worker-b']['physical_id']=bad['workers']['worker-a']['physical_id'];self.assertFalse(validate_configuration(bad)['passed'])
        bad=copy.deepcopy(c);bad['workers']['worker-b']['token_env']=bad['admin_token_env'];self.assertFalse(validate_configuration(bad)['passed'])
        bad=copy.deepcopy(c);bad['password']='SECRET_PASSWORD';r=validate_configuration(bad);self.assertFalse(r['passed']);self.assertNotIn('SECRET_PASSWORD',json.dumps(r))
        after=copy.deepcopy(c);after['tenants']['research']['max_pending']+=1;r=migration_check(c,after);self.assertTrue(r['candidate_valid']);self.assertTrue(r['requires_coordinated_migration']);self.assertFalse(r['can_hot_reload']);self.assertEqual(r['changes']['tenants']['changed'],1)
        self.assertEqual(migration_check(c,c)['status'],'no_structural_change_detected');self.assertEqual(migration_check(c,bad)['status'],'blocked_invalid_config')

    def test_export_triage_fixed_allowlist_and_hash(self):
        s=summary();s['workers'][0]['state']='quarantined';s['workers'][0]['faults']=['SECRET_FAULT'];s['workers'][1]['state']='offline'
        v=serving();v['replicas'][0]['healthy']=False;v['usage']['aggregates'][0]['state']='uncertain'
        e=diagnostic_export(s,rows(),v,NOW);digest=e.pop('sha256');self.assertEqual(digest,hashlib.sha256(canonical(e)).hexdigest())
        raw=canonical(e)
        for forbidden in (b'SECRET',b'private-',b'receipt-',b'GPU-private',b'10.0.0.',b'daily_usage_tokens',b'input_tokens',b'output_tokens',b'wall_seconds'):
            self.assertNotIn(forbidden,raw)
        self.assertLess(len(raw),MAX_DIAGNOSTIC)
        codes={x['code'] for x in e['triage']}
        self.assertTrue({'hardware_fault','offline_worker','queue_without_available_worker','serving_replica_unhealthy','serving_uncertain_receipts','forecast_unavailable'}<=codes)
        self.assertTrue(all((ROOT / x['runbook']).is_file() for x in e['triage']))
    def test_config_guard_and_last_good_cli(self):
        c=json.loads((ROOT/'cluster.example.json').read_text());self.assertTrue(validate_configuration(c)['passed'])
        for key,value in [('routing_mode','invalid'),('max_running',100001),('result_retention_seconds',31536001),('completion_target_seconds',86401),('software_slice_only',True)]:
            bad=copy.deepcopy(c);bad['tenants']['research'][key]=value
            self.assertFalse(validate_configuration(bad)['passed'],key)
        for key,value in [('max_temperature_c',200),('max_kv_utilization',.9),('kv_capacity_bytes',100),('tail_drain',True)]:
            bad=copy.deepcopy(c);bad['workers']['worker-a'][key]=value
            self.assertFalse(validate_configuration(bad)['passed'],key)
        newer=copy.deepcopy(c);newer['tenants']['research']['max_pending']+=1
        fp=config_fingerprint(c)
        self.assertEqual(rollback_check(newer,c,fp)['status'],'requires_review_backup_drain_rollback')
        self.assertEqual(rollback_check(newer,c,'0'*64)['status'],'blocked_last_good_mismatch')
        self.assertEqual(rollback_check(bad,c,fp)['status'],'blocked_invalid_config')
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);old=root/'old.json';current=root/'current.json';old.write_text(json.dumps(c));current.write_text(json.dumps(newer))
            cli=[sys.executable,str(ROOT/'enterprise_ops.py')]
            res=subprocess.run([*cli,'config-fingerprint','--cluster',str(old)],capture_output=True,text=True,check=True)
            self.assertEqual(json.loads(res.stdout)['config_sha256'],fp)
            args=[*cli,'rollback-check','--current',str(current),'--last-good',str(old),'--expected-last-good-sha256']
            res=subprocess.run([*args,fp],capture_output=True,text=True,check=True);self.assertEqual(json.loads(res.stdout)['actions_executed'],0)
            res=subprocess.run([*args,'0'*64],capture_output=True,text=True);self.assertEqual(res.returncode,2)
            self.assertEqual(json.loads(old.read_text()),c);self.assertEqual(json.loads(current.read_text()),newer)

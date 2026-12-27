"""Read-only enterprise capacity planning, redacted diagnostics and config review.

Observations remain in their own units: static workers/jobs versus serving
replicas/requests/tokens. No GPU sizing, model invocation, live migration,
network requests, secret resolution, or automated actions.
"""
from __future__ import annotations
import argparse,collections,hashlib,json,math,os,re,statistics,time,zipfile
from pathlib import Path
from ops_capacity import overview as static_overview

MAX_INPUT=4*1024*1024;MAX_DIAGNOSTIC=256*1024
ID=re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}')
STATES={'pending','running','uncertain','rejected','reconciled','succeeded','failed','completed','cancelled','expired'}
FIXED_WORKER_STATES={'ready','busy','offline','unregistered','quarantined','drained','starting','failed'}
SECRET_KEYS={'password','token','api_key','client_secret','private_key','secret_key','access_key','authorization','credential','credentials','bearer_token','refresh_token','access_token','dsn','connection_string'}


def require(ok,msg='invalid enterprise operations input'):
    if not ok:raise ValueError(msg)
def integer(x,lo=0,hi=10**12):require(type(x) is int and lo<=x<=hi);return x
def number(x,lo=0,hi=10**12):require(type(x) in (int,float) and lo<=x<=hi and math.isfinite(x));return float(x)
def ident(x):require(type(x) is str and bool(ID.fullmatch(x)));return x
def percentile(values,q):
    if not values:return None
    return round(sorted(values)[max(0,math.ceil(q*len(values))-1)],4)
def canonical(x):
    raw=json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=True,allow_nan=False).encode();require(len(raw)<=MAX_INPUT,'input exceeds bound');return raw


def queue_quality(history,trend,now):
    if trend.get('status')!='trend_only':return {'confidence':'unavailable','reason':trend.get('reason','insufficient_observation'),'holdout_mae_jobs':None,'slope_sensitivity_jobs_per_minute':None}
    samples=[(number(r['ts']),integer(r['queued'])) for r in history[-61:] if r.get('node')=='__cluster__' and now-3600<=r['ts']<=now]
    def slopes(a):return [(v-u)*60/(b-t) for i,(t,u) in enumerate(a) for b,v in a[i+1:] if b>t]
    rates=slopes(samples);hold=[]
    for i in range(max(10,len(samples)-5),len(samples)):
        xs=samples[:i];r=statistics.median(slopes(xs));t,v=xs[-1];target=samples[i];hold.append(abs(max(0,v+r*(target[0]-t)/60)-target[1]))
    mae=statistics.mean(hold) if hold else None;low=percentile(rates,.25);high=percentile(rates,.75)
    grade='moderate' if len(samples)>=20 and len(hold)>=3 and mae is not None and mae<=max(2,0.2*samples[-1][1]) else 'low'
    return {'confidence':grade,'reason':'recent stable capacity; empirical holdout, not a calibrated probability','holdout_mae_jobs':round(mae,3) if mae is not None else None,'holdout_points':len(hold),'slope_sensitivity_jobs_per_minute':{'p25':low,'p75':high},'method':'median pairwise net queue slope; observational forecast only'}


def serving_observation(status,now,alias=None):
    if status is None or not status.get('enabled',False):return {'scope':'SERVING_REPLICAS_ONLY','enabled':False,'confidence':'unavailable','reason':'serving_disabled'}
    reps=status['replicas'];usage=status['usage'];rows=usage['aggregates'];recent=usage['recent'];day=integer(usage['day'])
    require(type(reps) is list and len(reps)<=128 and type(rows) is list and len(rows)<=4096 and type(recent) is list and len(recent)<=100,'invalid serving observation size')
    selected=[r for r in reps if alias is None or r.get('model')==alias];ids=set();healthy=0;inflight=0
    for r in selected:
        rid=ident(r['id']);require(rid not in ids and type(r['healthy']) is bool);ids.add(rid);healthy+=r['healthy'];inflight+=integer(r['local_inflight'],0,128)
    counts=collections.Counter();totals={'charged':0,'input_tokens':0,'output_tokens':0};all_count=0
    for r in rows:
        count=integer(r['requests']);all_count+=count
        if alias is not None and r.get('model')!=alias:continue
        state=r.get('state');require(state in STATES);counts[state]+=count
        for k in totals:totals[k]+=integer(r[k])
    # Ledger's daily aggregate is complete only if it matches the recent
    # bounded receipt list. A filled/truncated snapshot must never infer rate.
    complete=day==int(now//86400) and len(recent)<100 and len(rows)<4096 and all_count==len(recent)
    chosen=[r for r in recent if alias is None or r.get('model')==alias];seen=set();window=[];lat=[];ttft=[];tpot=[]
    for r in chosen:
        rid=ident(r['id']);require(rid not in seen);seen.add(rid);created=number(r['created']);updated=number(r['updated']);require(created<=updated<=now+5 and created<=now+5)
        state=r.get('state');require(state in STATES)
        if now-900<=created<=now:window.append((created,state))
        if state in ('succeeded','completed'):
            for k,target in (('wall',lat),('ttft',ttft),('tpot',tpot)):
                if r.get(k) is not None:target.append(number(r[k],0,3600))
    out={'scope':'SERVING_REPLICAS_ONLY','enabled':True,'configured_replicas':len(selected),'healthy_replicas':healthy,'local_inflight_requests':inflight,'daily_receipts_by_state':dict(sorted(counts.items())),'daily_usage_tokens':totals,'recent_receipts':len(chosen),'recent_completed_latency_sample_count':len(lat),'recent_p90_wall_seconds':percentile(lat,.9) if len(lat)>=10 else None,'recent_p90_ttft_seconds':percentile(ttft,.9) if len(ttft)>=10 else None,'recent_p90_tpot_seconds':percentile(tpot,.9) if len(tpot)>=10 else None,'confidence':'unavailable','reason':'insufficient_or_truncated_receipts','observed_requests_per_minute':None,'next_15m_requests_trend':None}
    # Closed daily coverage and full 15 minute observation window, not sparse
    # or recently truncated data. Receipts are accepted attempts, not all demand.
    if complete and now-day*86400>=900 and len(window)>=10 and max(t for t,_ in window)>=now-120:
        buckets=[sum(now-900+300*i<=t<(now-600+300*i) or i==2 and t==now for t,_ in window) for i in range(3)]
        slopes=[buckets[1]-buckets[0],buckets[2]-buckets[1],(buckets[2]-buckets[0])/2];delta=statistics.median(slopes)
        projected=sum(max(0,round(buckets[-1]+i*delta)) for i in (1,2,3))
        out.update(confidence='low' if len(window)<30 or max(buckets)-min(buckets)>max(3,statistics.mean(buckets)) else 'moderate',reason='complete bounded daily receipt coverage; admitted request trend only',observed_requests_per_minute=round(len(window)/15,4),next_15m_requests_trend=projected,observed_5m_buckets=buckets,method='median three-bucket slope; not unadmitted demand or SLA forecast')
    return out


def _scenario(summary,serving,scenario,now):
    required={'pool','profile','demand_per_minute','sla_p90_seconds','reserve_fraction','benchmark'};optional={'topology','price'}
    require(type(scenario) is dict and required<=set(scenario)<=required|optional,'invalid reviewed planning scenario')
    pool=scenario['pool'];profile=ident(scenario['profile']);require(pool in ('static','serving'))
    demand=number(scenario['demand_per_minute'],.001,10**9);sla=number(scenario['sla_p90_seconds'],.001,3600);reserve=number(scenario['reserve_fraction'],0,.8)
    b=scenario['benchmark'];require(type(b) is dict and set(b)=={'profile','scope','sample_count','observed_at','per_unit_per_minute','p90_seconds'} and b['profile']==profile and b['scope']=='operator_measured','explicit same-workload operator benchmark required')
    rate=number(b['per_unit_per_minute'],.001,10**9);p90=number(b['p90_seconds'],.001,3600);n=integer(b['sample_count'],1,10**9);stamp=number(b['observed_at'])
    evidence_ok=n>=20 and 0<=now-stamp<=7*86400
    configured=[];available=[];domainmap={};shared=0
    if pool=='static':
        require('topology' not in scenario,'static topology comes only from reviewed Worker configuration')
        for w in summary['workers']:
            profiles=w.get('profiles',[w['profile']])
            if profile not in profiles:continue
            wid=ident(w['id']);configured.append(wid);shared+=len(profiles)>1
            if w['state'] in ('ready','busy') and not w['drained'] and integer(w['capacity_bytes'],hi=2**63-1)>0:
                available.append(wid);domainmap[wid]={'node':w.get('node'),'rack':w.get('rack'),'power':w.get('power_domain')}
    else:
        require(serving is not None and serving.get('enabled') is True,'serving plane unavailable')
        for r in serving['replicas']:
            if r.get('model')!=profile:continue
            rid=ident(r['id']);configured.append(rid)
            if r['healthy'] is True:available.append(rid)
        topo=scenario.get('topology')
        if topo is not None:
            require(type(topo) is dict and set(topo)==set(configured),'topology must enumerate selected replicas')
            for rid,v in topo.items():require(type(v) is dict and set(v)=={'node','rack','power'} and all(type(x) is str and bool(ID.fullmatch(x)) for x in v.values()),'invalid reviewed replica topology');domainmap[rid]=v
    require(len(configured)==len(set(configured)) and len(configured)<=128,'duplicate or oversized planning units')
    usable=rate*(1-reserve);target=math.ceil(demand/usable);feasible=evidence_ok and p90<=sla and bool(configured) and target<=128
    domains={}
    for key in ('node','rack','power'):
        labels=[domainmap.get(w,{}).get(key) for w in available]
        if not labels or any(type(x) is not str or not x for x in labels):domains[key]={'status':'unknown_missing_reviewed_labels','survivors':None,'shortfall':None};continue
        remaining=len(labels)-max(collections.Counter(labels).values());domains[key]={'status':'planning_only','survivors':remaining,'shortfall':max(0,target-remaining) if feasible else None}
    out={'scope':'OPERATOR_SUPPLIED_UNIT_SCENARIO_NOT_GPU_SIZING','pool':pool,'profile':profile,'unit':'worker' if pool=='static' else 'serving_replica','configured_units':len(configured),'available_units':len(available),'shared_profile_workers':shared,'demand_per_minute':demand,'sla_p90_seconds':sla,'reserve_fraction':reserve,'benchmark_sample_count':n,'benchmark_p90_seconds':p90,'benchmark_evidence_usable':evidence_ok,'benchmark_meets_sla_floor':p90<=sla,'required_operating_units':target if feasible else None,'current_shortfall_units':max(0,target-len(available)) if feasible else None,'failure_domains':domains,'confidence':'operator_measurement_not_independently_verified' if feasible else 'insufficient_or_infeasible','reason':'steady-state unit throughput scenario; queue latency and simultaneous faults unverified','physical_gpu_count_recommended':None,'actions_executed':0}
    if 'price' in scenario:
        p=scenario['price'];require(type(p) is dict and set(p)=={'currency','per_unit_hour','billable_hours'} and type(p['currency']) is str and re.fullmatch(r'[A-Z]{3}',p['currency']),'explicit currency and price required')
        price=number(p['per_unit_hour'],0,10**9);hours=number(p['billable_hours'],.001,8760)
        out['cost']={'currency':p['currency'],'configured_unit_cost':round(len(configured)*price*hours,2),'scenario_unit_cost':round(target*price*hours,2) if feasible else None,'scope':'operator unit price only; excludes storage/network/other overhead'}
    return out


def planning_overview(summary,history,serving_status=None,scenario=None,now=None):
    now=time.time() if now is None else number(now);static=static_overview(summary,history,now=now)
    out={'scope':'READ_ONLY_ENTERPRISE_PLANNING','observed_at':now,'static':static,'static_queue_forecast_quality':queue_quality(history,static['queue_forecast'],now),'serving':serving_observation(serving_status,now),'physical_gpu_count_recommended':None,'actions_executed':0}
    if scenario is not None:out['scenario']=_scenario(summary,serving_status,scenario,now)
    return out


def diagnostic_snapshot(summary,history,serving_status=None,now=None):
    """Aggregate allowlist only. Never copy arbitrary source fields/reason text."""
    now=time.time() if now is None else number(now);p=planning_overview(summary,history,serving_status,now=now);s=p['static'];trend=s['queue_forecast'];q=p['static_queue_forecast_quality'];v=p['serving']
    states=collections.Counter()
    for w in summary['workers']:states[w['state'] if w.get('state') in FIXED_WORKER_STATES else 'other']+=1
    db=summary.get('control_plane',{}).get('database',{}).get('mode');db=db if db in ('sqlite','postgres','postgresql') else 'unknown'
    # No raw Node/Worker IDs, profile/model names, tenant names, receipt IDs,
    # request text, endpoint/host/addresses, token digests or configuration.
    out={'schema':'gf-redacted-diagnostic-v1','scope':'AGGREGATE_ONLY','observed_at':now,'worker_counts':{'configured':s['configured_workers'],'cpu':s['cpu_workers'],'non_cpu':s['non_cpu_workers'],'online':s['online_workers'],'available':s['available_workers'],'states':dict(states),'node_count':len(s['worker_counts_by_node']),'profile_count':len(s['profiles']),'queued_jobs':s['queued_jobs'],'worst_node_survivors':s['worst_single_node_model_remaining_online_workers']},'queue_forecast':{'sample_count':trend['sample_count'],'queue_15m':trend['queue_15m'],'queue_60m':trend['queue_60m'],'confidence':q['confidence'],'holdout_mae_jobs':q['holdout_mae_jobs']},'serving':{'enabled':v['enabled']},'database_mode':db,'hardware_verified':False,'actions_executed':0}
    if v['enabled']:
        out['serving'].update({k:v[k] for k in ('configured_replicas','healthy_replicas','local_inflight_requests','daily_receipts_by_state','daily_usage_tokens','recent_receipts','recent_completed_latency_sample_count','recent_p90_wall_seconds','recent_p90_ttft_seconds','recent_p90_tpot_seconds','confidence','observed_requests_per_minute','next_15m_requests_trend')})
    require(len(canonical(out))<=MAX_DIAGNOSTIC,'diagnostic exceeds bound');return out

_DIAG_KEYS=set('schema scope observed_at worker_counts configured cpu non_cpu online available states node_count profile_count queued_jobs worst_node_survivors queue_forecast sample_count queue_15m queue_60m confidence holdout_mae_jobs serving enabled database_mode hardware_verified actions_executed configured_replicas healthy_replicas local_inflight_requests daily_receipts_by_state daily_usage_tokens recent_receipts recent_completed_latency_sample_count recent_p90_wall_seconds recent_p90_ttft_seconds recent_p90_tpot_seconds observed_requests_per_minute next_15m_requests_trend charged input_tokens output_tokens'.split())|STATES|FIXED_WORKER_STATES|{'other'}
_DIAG_STR={'gf-redacted-diagnostic-v1','AGGREGATE_ONLY','unavailable','low','moderate','sqlite','postgres','postgresql','unknown'}
def _diagnostic_tree(v,depth=0):
    require(depth<=8,'invalid diagnostic nesting')
    if type(v) is dict:
        require(set(v)<=_DIAG_KEYS,'unreviewed diagnostic key')
        for x in v.values():_diagnostic_tree(x,depth+1)
    elif type(v) is str:require(v in _DIAG_STR,'unreviewed diagnostic value')
    elif v is None or type(v) is bool:pass
    else:number(v,0,10**15)

def write_diagnostic(path,snapshot):
    require(type(snapshot) is dict and snapshot.get('schema')=='gf-redacted-diagnostic-v1' and snapshot.get('scope')=='AGGREGATE_ONLY','redacted diagnostic required');_diagnostic_tree(snapshot)
    raw=canonical(snapshot)+b'\n';require(len(raw)<=MAX_DIAGNOSTIC,'diagnostic exceeds bound');digest=hashlib.sha256(raw).hexdigest();path=Path(path)
    # Exclusive local private file; never archive environment, logs, database
    # or caller-controlled file inventory. On failure only our new file removed.
    fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,0o600)
    try:
        with os.fdopen(fd,'wb') as f,zipfile.ZipFile(f,'w',compression=zipfile.ZIP_STORED) as z:
            z.writestr('diagnostic.json',raw);z.writestr('sha256.json',canonical({'diagnostic.json':digest})+b'\n')
        return {'scope':'REDACTED_LOCAL_PACKAGE_NOT_UPLOADED','entries':2,'diagnostic_sha256':digest,'bytes':path.stat().st_size}
    except BaseException:path.unlink(missing_ok=True);raise


# Fixed, reviewable actions. Never include operator-provided text, fault detail,
# identifiers, or commands. An observation is not proof of root cause.
TRIAGE_ACTIONS={
    'hardware_fault':('critical','Review fault inventory and physical telemetry. Keep affected Workers fenced; confirm the old process stopped and remediation verified before recovery.','docs/monitoring.md'),
    'offline_worker':('warning','Check Worker registration, heartbeat, network/TLS and readiness on the operator-owned cluster. Do not release uncertain leases automatically.','docs/worker-rollout.md'),
    'maintenance':('info','Review drain and guarded rollout status. Resume only through the established maintenance or rollout workflow.','docs/worker-rollout.md'),
    'queue_without_available_worker':('warning','Review queued profiles, Worker capacity and maintenance before admitting more work. Do not infer required GPUs from queue depth.','docs/enterprise-operations.md'),
    'serving_replica_unhealthy':('warning','Review replica health, TLS/model identity and controller gate status; do not bypass admission gates.','docs/serving-controller.md'),
    'serving_uncertain_receipts':('critical','Reconcile uncertain receipts against verified execution outcomes before retrying or releasing capacity.','docs/enterprise-serving.md'),
    'forecast_unavailable':('info','Wait for fresh continuous capacity observations; do not treat missing forecasts as zero demand.','docs/enterprise-operations.md'),
}

def diagnostic_export(summary,history,serving_status=None,now=None):
    """One bounded aggregate support export; no names, tokens, receipts or raw logs."""
    now=time.time() if now is None else number(now)
    snapshot=diagnostic_snapshot(summary,history,serving_status,now)
    # Tenant-linked usage and latency may reveal customer activity even if
    # names are omitted. The support export omits them (unlike local summary).
    serving=snapshot['serving']
    snapshot['serving']={k:serving[k] for k in ('enabled','configured_replicas','healthy_replicas','local_inflight_requests') if k in serving}
    base=static_overview(summary,history,now=now)
    counts=collections.Counter()
    for item in base['priorities']:
        if item['code'] in TRIAGE_ACTIONS:counts[item['code']]+=integer(item['count'])
    if serving['enabled']:
        unhealthy=serving['configured_replicas']-serving['healthy_replicas']
        if unhealthy:counts['serving_replica_unhealthy']=unhealthy
        uncertain=serving['daily_receipts_by_state'].get('uncertain',0)
        if uncertain:counts['serving_uncertain_receipts']=uncertain
    if snapshot['queue_forecast']['confidence']=='unavailable':counts['forecast_unavailable']=1
    triage=[{'code':code,'severity':TRIAGE_ACTIONS[code][0],'count':counts[code],
             'next_step':TRIAGE_ACTIONS[code][1],'runbook':TRIAGE_ACTIONS[code][2]}
            for code in sorted(counts,key=lambda code:({'critical':0,'warning':1,'info':2}[TRIAGE_ACTIONS[code][0]],code))]
    _diagnostic_tree(snapshot)
    payload={'schema':'tk-support-export-v1','scope':'AGGREGATE_ONLY_NO_CUSTOMER_RECORDS',
             'diagnostic':snapshot,'triage':triage}
    raw=canonical(payload);require(len(raw)<=MAX_DIAGNOSTIC,'diagnostic exceeds bound')
    # Digest covers canonical UTF-8 JSON of all envelope fields except sha256.
    return {**payload,'sha256':hashlib.sha256(raw).hexdigest()}


def _secret_fields(obj,depth=0):
    require(depth<=32,'configuration nesting limit')
    if type(obj) is dict:return any(type(k) is not str or k.lower() in SECRET_KEYS or _secret_fields(v,depth+1) for k,v in obj.items())
    if type(obj) is list:return any(_secret_fields(v,depth+1) for v in obj)
    return False


def validate_configuration(cluster,serving=None):
    """Structural static checks only; never instantiate credentials/model/DB/router."""
    from hub import Policy,WorkerPolicy,OrgPolicy,gpu_id
    from software_slices import parse_layout
    checks={};issues=[];counts={'tenants':0,'workers':0,'organizations':0,'serving_replicas':0}
    def run(code,fn):
        try:fn();checks[code]=True
        except (ValueError,TypeError,KeyError,AttributeError,OverflowError,RecursionError):checks[code]=False;issues.append(code)
    def structure():
        canonical(cluster);require(type(cluster) is dict and {'admin_token_env','tenants','workers'}<=set(cluster));require(type(cluster['tenants']) is dict and 1<=len(cluster['tenants'])<=256 and type(cluster['workers']) is dict and 1<=len(cluster['workers'])<=128);require(type(cluster.get('organizations',{})) is dict and len(cluster.get('organizations',{}))<=256)
        counts.update(tenants=len(cluster['tenants']),workers=len(cluster['workers']),organizations=len(cluster.get('organizations',{})))
    run('cluster_structure',structure)
    run('not_simulation_runtime_configuration',lambda:require(cluster.get('simulation_only',False) is False))
    run('no_inline_secret_fields',lambda:require(not _secret_fields(cluster) and not _secret_fields(serving)))
    def creds():
        names=set()
        def ref(x):require(type(x) is str and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,127}',x) and x not in names,'duplicate/invalid credential reference');names.add(x)
        ref(cluster['admin_token_env'])
        if cluster.get('metrics_token_env'):ref(cluster['metrics_token_env'])
        for key in ('tenants','workers','tenant_keys','operator_keys','hardware_observers'):
            for n,v in cluster.get(key,{}).items():
                ident(n);require(type(v) is dict)
                if key=='tenants' and not v.get('token_env'):continue
                ref(v['token_env'])
        for v in cluster.get('tenant_keys',{}).values():require(v['tenant'] in cluster['tenants'] and v['scope'] in ('read','submit','full'))
        for v in cluster.get('operator_keys',{}).values():require(v['role'] in ('operator','viewer'))
    run('credential_reference_shape_and_uniqueness',creds)
    def tenants():
        profiles={'matmul'}|set(cluster.get('inference_profiles',{}));orgs=cluster.get('organizations',{})
        for n,v in cluster['tenants'].items():
            ident(n);d={k:x for k,x in v.items() if k!='token_env'};require(type(d.get('profiles')) in (list,tuple) and bool(d['profiles']) and len(set(d['profiles']))==len(d['profiles']) and set(d['profiles'])<=profiles);d['profiles']=tuple(d['profiles']);t=Policy(**d)
            for x in (t.weight,t.max_pending,t.max_bytes,t.daily_units,t.max_running,t.wait_seconds,t.result_retention_seconds):integer(x,1,2**63-1)
            require(t.organization=='' or t.organization in orgs);require(type(t.software_slice_only) is bool and (not t.software_slice_only or len(t.profiles)==1 and t.routing_mode=='fair'))
            require(t.routing_mode in ('fair','cost_sla') and type(t.trust_domain) is str and len(t.trust_domain)<=128)
            integer(t.completion_target_seconds,0,86400);integer(t.max_running,1,100000);integer(t.result_retention_seconds,1,31536000)
            integer(t.max_pending_units,0,10**12);integer(t.max_running_units,0,10**12)
            require(not (t.max_pending_units and t.max_running_units and t.max_running_units>t.max_pending_units))
        for n,v in orgs.items():
            ident(n);o=OrgPolicy(**v)
            for x in (o.max_pending,o.max_running,o.max_bytes,o.daily_units):integer(x,1,2**63-1)
    run('tenant_organization_and_profile_references',tenants)
    def workers():
        profiles={'matmul'}|set(cluster.get('inference_profiles',{}));static=set();pools={};slots=collections.Counter();slice_owners=set()
        for n,v in cluster['workers'].items():
            ident(n);w=WorkerPolicy(**{k:x for k,x in v.items() if k!='token_env'});require(w.backend in ('cpu','cuda','vllm') and w.profile in profiles and w.node!='__cluster__');ident(w.node);integer(w.batch_size,1,64);integer(w.batch_bytes,1,2**63-1)
            require(all(type(x) is str and len(x)<=128 for x in (w.rack,w.power_domain,w.trust_domain)) and type(w.engine_revision) is str and 1<=len(w.engine_revision)<=128)
            integer(w.min_free_mib,0,65536);integer(w.max_temperature_c,40,100);number(w.max_kv_utilization,0,1);integer(w.kv_capacity_bytes,0,2**50)
            require(not w.max_kv_utilization or w.backend=='vllm')
            require(not w.kv_capacity_bytes or w.backend=='vllm' and w.max_kv_utilization)
            require(type(w.tail_drain) is bool and (not w.tail_drain or w.backend=='vllm' and w.kv_capacity_bytes))
            if w.backend=='cpu':require(type(w.physical_id) is str and w.physical_id.startswith('demo-cpu-') and number(w.rate_yuan_hour)==0)
            else:number(w.rate_yuan_hour)
            if w.physical_id=='auto':
                require(w.backend!='cpu' and type(w.allowed_uuids) in (list,tuple) and w.allowed_uuids);pool={gpu_id(x) for x in w.allowed_uuids};require(len(pool)==len(w.allowed_uuids));require(w.node not in pools or pools[w.node]==pool);pools[w.node]=pool;slots[w.node]+=1
            else:
                require(not w.allowed_uuids);uid=(ident(w.physical_id).lower() if w.backend=='cpu' else gpu_id(w.physical_id));require(uid not in static);static.add(uid)
            if w.software_slices is not None:
                layout=parse_layout(w.software_slices,w.backend);aliases=layout.profiles if layout.heterogeneous else (w.profile,);require(w.profile in aliases and set(aliases)<=profiles)
                for part in layout.slices:
                    owner=cluster['tenants'].get(part.tenant);require(owner is not None and owner.get('software_slice_only') is True and tuple(owner['profiles'])==(part.profile if layout.heterogeneous else w.profile,) and owner.get('trust_domain','')==w.trust_domain)
                    slice_owners.add(part.tenant)
        require(all(not v.get('software_slice_only') or n in slice_owners for n,v in cluster['tenants'].items()))
        seen=set(static)
        for node,ids in pools.items():require(not seen&ids and slots[node]<=len(ids));seen.update(ids)
    run('worker_device_pool_and_slice_consistency',workers)
    if serving is not None:
        def serving_check():
            from serving_plane import validate_config
            from urllib.parse import urlsplit
            import ipaddress
            canonical(serving);validate_config(serving,cluster['tenants']);reps=serving['router']['replicas'];counts['serving_replicas']=len(reps)
            for r in reps.values():
                u=urlsplit(r['endpoint']);require(u.scheme in ('https','http') and u.hostname and not u.username and not u.password and u.path in ('','/') and not u.query and not u.fragment)
                ip=ipaddress.ip_address(r.get('connect_ip') or u.hostname);networks=[ipaddress.ip_network(x) for x in ('10.0.0.0/8','172.16.0.0/12','192.168.0.0/16','fc00::/7')];require(ip.is_loopback or any(ip in net for net in networks));require(u.scheme=='https' or ip.is_loopback)
        run('serving_registry_policy_and_endpoint_shape',serving_check)
    return {'scope':'STATIC_CONFIGURATION_REVIEW_ONLY','passed':all(checks.values()),'checks':checks,'issues':issues,'counts':counts,'runtime_verified':False,'credential_values_read':False,'actions_executed':0}


def migration_check(previous,candidate,previous_serving=None,candidate_serving=None):
    before=validate_configuration(previous,previous_serving);after=validate_configuration(candidate,candidate_serving)
    changes={}
    if type(previous) is not dict or type(candidate) is not dict:return {'scope':'STATIC_CONFIG_MIGRATION_REVIEW_NOT_EXECUTED','previous_valid':before['passed'],'candidate_valid':after['passed'],'candidate_issues':after['issues'],'changed':True,'changes':{},'can_hot_reload':False,'requires_coordinated_migration':True,'status':'blocked_invalid_config','runtime_or_schema_migration_verified':False,'actions_executed':0}
    def compare(a,b,label):
        a=a if type(a) is dict else {};b=b if type(b) is dict else {};common=set(a)&set(b);changes[label]={'added':len(set(b)-set(a)),'removed':len(set(a)-set(b)),'changed':sum(canonical(a[k])!=canonical(b[k]) for k in common)}
    for key in ('tenants','workers','organizations','inference_profiles','tenant_keys','operator_keys','hardware_observers'):compare(previous.get(key,{}),candidate.get(key,{}),key)
    compare(previous,candidate,'cluster_sections');compare(previous_serving or {},candidate_serving or {},'serving_sections')
    differs=canonical(previous)!=canonical(candidate) or canonical(previous_serving)!=canonical(candidate_serving)
    return {'scope':'STATIC_CONFIG_MIGRATION_REVIEW_NOT_EXECUTED','previous_valid':before['passed'],'candidate_valid':after['passed'],'candidate_issues':after['issues'],'changed':differs,'changes':changes,'can_hot_reload':False,'requires_coordinated_migration':differs,'status':'blocked_invalid_config' if not(before['passed'] and after['passed']) else 'requires_review_backup_drain_rollback' if differs else 'no_structural_change_detected','runtime_or_schema_migration_verified':False,'actions_executed':0}


def config_fingerprint(cluster,serving=None):
    """Canonical local config identity; not certification of runtime or schema."""
    return hashlib.sha256(canonical({'cluster':cluster,'serving':serving})).hexdigest()

def rollback_check(current,last_good,expected_sha256,current_serving=None,last_good_serving=None):
    """Review a rollback against a separately recorded, operator-approved hash.
    Never edit live files, DB policy hashes, or automatically restart a service.
    """
    require(type(expected_sha256) is str and re.fullmatch(r'[0-9a-f]{64}',expected_sha256),'invalid last-good fingerprint')
    if config_fingerprint(last_good,last_good_serving)!=expected_sha256:
        return {'scope':'STATIC_ROLLBACK_PREVIEW_ONLY','status':'blocked_last_good_mismatch','actions_executed':0,'runtime_verified':False}
    review=migration_check(current,last_good,current_serving,last_good_serving)
    return {'scope':'STATIC_ROLLBACK_PREVIEW_ONLY','status':'blocked_invalid_config' if not (review['previous_valid'] and review['candidate_valid']) else 'requires_review_backup_drain_rollback' if review['changed'] else 'no_structural_change_detected',
            'last_good_hash_matches':True,'review':review,'runtime_verified':False,'actions_executed':0}


def read_json(path):
    with Path(path).open('rb') as f:raw=f.read(MAX_INPUT+1)
    require(len(raw)<=MAX_INPUT,'input exceeds bound')
    def pairs(items):
        o={}
        for k,v in items:require(k not in o,'duplicate JSON key');o[k]=v
        return o
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=lambda _:(_ for _ in ()).throw(ValueError('nonfinite JSON')))


def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='action',required=True)
    for mode in ('plan','diagnostic'):
        q=s.add_parser(mode);q.add_argument('--summary',required=True);q.add_argument('--history',required=True);q.add_argument('--serving');q.add_argument('--now',type=float)
        if mode=='plan':q.add_argument('--scenario')
        else:q.add_argument('--output',required=True)
    q=s.add_parser('validate-config');q.add_argument('--cluster',required=True);q.add_argument('--serving')
    q=s.add_parser('migration-check');q.add_argument('--previous',required=True);q.add_argument('--candidate',required=True);q.add_argument('--previous-serving');q.add_argument('--candidate-serving')
    q=s.add_parser('config-fingerprint');q.add_argument('--cluster',required=True);q.add_argument('--serving')
    q=s.add_parser('rollback-check');q.add_argument('--current',required=True);q.add_argument('--last-good',required=True);q.add_argument('--expected-last-good-sha256',required=True);q.add_argument('--current-serving');q.add_argument('--last-good-serving')
    a=p.parse_args()
    try:
        def optional(x):return read_json(x) if x else None
        if a.action in ('plan','diagnostic'):
            summary=read_json(a.summary);history=read_json(a.history);serving=optional(a.serving)
            result=planning_overview(summary,history,serving,optional(a.scenario),a.now) if a.action=='plan' else write_diagnostic(a.output,diagnostic_snapshot(summary,history,serving,a.now))
        elif a.action=='validate-config':result=validate_configuration(read_json(a.cluster),optional(a.serving))
        elif a.action=='migration-check':result=migration_check(read_json(a.previous),read_json(a.candidate),optional(a.previous_serving),optional(a.candidate_serving))
        elif a.action=='config-fingerprint':
            cluster=read_json(a.cluster);serving=optional(a.serving);result=validate_configuration(cluster,serving)
            if result['passed']:result['config_sha256']=config_fingerprint(cluster,serving)
        else:result=rollback_check(read_json(a.current),read_json(a.last_good),a.expected_last_good_sha256,optional(a.current_serving),optional(a.last_good_serving))
        print(json.dumps(result,indent=2));return 2 if result.get('passed') is False or str(result.get('status','')).startswith('blocked_') else 0
    except (ValueError,TypeError,KeyError,OSError,AttributeError,OverflowError,RecursionError):
        # Deliberately never echo arbitrary submitted content, paths or errors.
        print(json.dumps({'status':'INVALID_OR_UNVERIFIED','actions_executed':0}),file=__import__('sys').stderr);return 2
if __name__=='__main__':raise SystemExit(main())

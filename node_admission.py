"""Controlled node trial eligibility and fleet acceptance (no automatic scheduling).

Uses the trusted local enrollment coordinator; approvals are scoped to exact
signed node revision, policy, short-lived nonce, and fresh posture. No GPU
execution is undertaken by default and no offline observation proves hardware.
"""
import argparse,contextlib,hashlib,hmac,json,os,re,secrets,time,uuid
from pathlib import Path
import node_enrollment as ne
from gpu_acceptance import inventory_gate,compare_completions,HTTP,accept

SCHEMA='gf-node-admission-v1';POLICY='gf-node-admission-policy-v1';POSTURE='gf-kubernetes-posture-v1';TTL=120
NODE_POSTURE_JSONPATH='{.metadata.uid}{"\\t"}{.status.conditions[?(@.type=="Ready")].status}{"\\t"}{.spec.unschedulable}{"\\t"}{.status.allocatable.nvidia\\.com/gpu}{"\\n"}'
DEFAULT_POLICY={'schema':POLICY,'max_age_seconds':300,'min_driver_major':535,'min_ram_mib':8192,'min_free_disk_mib':10240,'min_logical_cpus':4,'min_network_mbps':1000,'min_gpus':1,'require_kubernetes':False,'min_free_gpu_hint':1}

def require(ok,msg):ne.require(ok,msg)
def sha(obj):return hashlib.sha256(ne.canonical(obj)).hexdigest()
def validate_policy(p):
    require(ne.fields(p,DEFAULT_POLICY) and p['schema']==POLICY and type(p['require_kubernetes']) is bool,'invalid approved posture policy')
    for k,lo,hi in [('max_age_seconds',30,900),('min_driver_major',1,2048),('min_ram_mib',1,2**40),('min_free_disk_mib',1,2**40),('min_logical_cpus',1,65536),('min_network_mbps',1,10**8),('min_gpus',1,16),('min_free_gpu_hint',0,16)]:require(ne.bounded_int(p[k],lo,hi),'invalid posture policy limits')
    require(p['min_free_gpu_hint']<=p['min_gpus'],'free GPU hint exceeds reviewed minimum')
    return p

def collect_kube_posture(context,node,runner=ne.run_bounded,clock=time.time):
    observed=ne.observe_kubernetes(context,node,runner)
    raw,_=runner(['kubectl','--context='+context,'--request-timeout=5s','get','node',node,'-o','jsonpath='+NODE_POSTURE_JSONPATH],timeout=8,limit=1024,kube=True)
    p=raw.rstrip('\n').split('\t');require(len(p)==4 and p[0]==observed['node_uid'] and p[1] in ('True','False','Unknown') and p[2] in ('','true','false') and ne._gpu_quantity(p[3])==observed['allocatable_gpu'],'inconsistent Kubernetes posture')
    return {'schema':POSTURE,'node_id':node,'observed_at':int(clock()),**observed,'ready':p[1]=='True','unschedulable':p[2]=='true'}

def evaluate_posture(report,policy,posture=None,now=None):
    ne.validate_report(report);validate_policy(policy);now=int(time.time()) if now is None else int(now);checks={}
    h=report['host'];devices=report['devices'];maximum=policy['max_age_seconds']
    checks['inventory_fresh']=0<=now-report['collected_at']<=maximum
    checks['not_container_or_unknown']=report['virtualization'] in ('bare_metal_candidate','virtual_machine')
    checks['no_mps_mig']=not report['mps_detected'] and all(d['mig'] in ne.MIG_OK for d in devices)
    checks['driver_floor']=all(int(d['driver_version'].split('.')[0])>=policy['min_driver_major'] for d in devices)
    checks['ram']=h['ram_total_mib']>=policy['min_ram_mib']
    checks['disk']=h['disk_free_mib']>=policy['min_free_disk_mib']
    checks['cpu']=h['logical_cpus']>=policy['min_logical_cpus']
    checks['network']=any(n['state']=='up' and n['speed_mbps'] is not None and n['speed_mbps']>=policy['min_network_mbps'] for n in h['network'])
    checks['gpu_count']=len(devices)>=policy['min_gpus']
    if policy['require_kubernetes'] or 'kubernetes' in report or posture is not None:
        names={'schema','node_id','observed_at','context_sha256','node_uid','allocatable_gpu','pod_summary','ready','unschedulable'}
        k=report.get('kubernetes');valid=ne.fields(posture,names) and posture['schema']==POSTURE and posture['node_id']==report['node_id'] and ne.bounded_int(posture['observed_at'],1,2**53) and type(posture['ready']) is bool and type(posture['unschedulable']) is bool and bool(k)
        if valid:
            # Reuse strict node observation schema for fresh resource hints.
            observed={name:posture[name] for name in ('context_sha256','node_uid','allocatable_gpu','pod_summary')}
            try:ne.validate_report({**report,'kubernetes':observed})
            except (ValueError,TypeError,KeyError):valid=False
        checks['kubernetes_binding']=bool(valid and k['context_sha256']==posture['context_sha256'] and k['node_uid']==posture['node_uid'])
        checks['kubernetes_fresh']=bool(valid and 0<=now-posture['observed_at']<=maximum)
        checks['kubernetes_ready']=bool(valid and posture['ready'] and not posture['unschedulable'])
        checks['kubernetes_capacity_hint']=bool(valid and posture['allocatable_gpu']==len(devices) and 0<=posture['allocatable_gpu']-posture['pod_summary']['active_gpu_request_hint'] and posture['allocatable_gpu']-posture['pod_summary']['active_gpu_request_hint']>=policy['min_free_gpu_hint'])
    return {'passed':all(checks.values()),'checks':checks,'observed_at':now,'expires_at':min(report['collected_at']+maximum,(posture['observed_at']+maximum if type(posture) is dict and ne.bounded_int(posture.get('observed_at'),1,2**53) else now+maximum)),'physical_hardware_proven':False,'eligible_for_scheduling':False}

def validate_challenge(c):
    keys=('schema','node_id','revision','plan_sha256','policy_sha256','action','operator','nonce','issued_at','expires_at','prior_event')
    require(ne.fields(c,keys) and c['schema']==SCHEMA and ne.node_ok(c['node_id']) and ne.bounded_int(c['revision'],1,2**31-1) and all(ne.digest_ok(c[k]) for k in ('plan_sha256','policy_sha256','nonce')) and c['action'] in ('approve','revoke') and (c['prior_event'] is None or type(c['prior_event']) is str and bool(re.fullmatch(r'[0-9a-f]{32}',c['prior_event']))) and ne.actor_ok(c['operator']) and ne.bounded_int(c['issued_at'],1,2**53) and type(c['expires_at']) is int and c['expires_at']==c['issued_at']+TTL,'invalid admission challenge')
    return c

def sign_decision(challenge,posture,reason,key):
    validate_challenge(challenge);ne._key(key)
    require(ne.clean_text(reason,256),'bounded operator reason required')
    require(challenge['action']!='revoke' or posture is None,'revocation takes no posture')
    data={'schema':SCHEMA,'challenge':challenge,'posture':posture,'reason_sha256':hashlib.sha256(reason.encode()).hexdigest()}
    return {**data,'signature':hmac.new(key,ne.canonical(data),hashlib.sha256).hexdigest()}

class NodeAdmission:
    def __init__(self,registry,policy=None):
        self.registry=registry;self._policy_json=ne.canonical(validate_policy(DEFAULT_POLICY if policy is None else policy));self.policy_sha=hashlib.sha256(self._policy_json).hexdigest()
        with registry.lock:registry.db.executescript('''
CREATE TABLE IF NOT EXISTS admission_challenges(nonce TEXT PRIMARY KEY,body TEXT NOT NULL,expires_at INTEGER NOT NULL,consumed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS admission_events(id TEXT PRIMARY KEY,node_id TEXT NOT NULL,revision INTEGER NOT NULL,plan_sha256 TEXT NOT NULL,policy_sha256 TEXT NOT NULL,action TEXT NOT NULL,operator TEXT NOT NULL,ts INTEGER NOT NULL,expires_at INTEGER NOT NULL,reason_sha256 TEXT NOT NULL,evaluation TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS current_admission(node_id TEXT PRIMARY KEY,event_id TEXT NOT NULL);
''')
    @property
    def policy(self):return json.loads(self._policy_json)
    def _current_event(self,node):
        row=self.registry.db.execute('SELECT event_id FROM current_admission WHERE node_id=?',(node,)).fetchone();return row[0] if row else None
    def _current(self,node):
        r=self.registry.db.execute('SELECT p.* FROM current_nodes c JOIN plans p ON p.node_id=c.node_id AND p.revision=c.revision WHERE c.node_id=?',(node,)).fetchone();require(r is not None,'reviewed node inventory missing');return r
    def issue(self,node_id,revision,action,operator):
        require(ne.node_ok(node_id) and ne.bounded_int(revision,1,2**31-1) and action in ('approve','revoke') and ne.actor_ok(operator),'invalid admission request')
        with self.registry.tx():
            now=self.registry._now();r=self._current(node_id);require(r['revision']==revision,'stale node inventory revision')
            self.registry.db.execute('DELETE FROM admission_challenges WHERE expires_at<?',(now,))
            require(self.registry.db.execute('SELECT COUNT(*) FROM admission_challenges WHERE consumed=0').fetchone()[0]<512,'admission challenge capacity reached')
            c={'schema':SCHEMA,'node_id':node_id,'revision':revision,'plan_sha256':r['plan_sha256'],'policy_sha256':self.policy_sha,'action':action,'operator':operator,'nonce':secrets.token_hex(32),'issued_at':now,'expires_at':now+TTL,'prior_event':self._current_event(node_id)}
            self.registry.db.execute('INSERT INTO admission_challenges VALUES(?,?,?,0)',(c['nonce'],ne.canonical(c).decode(),c['expires_at']));return c
    def transition(self,envelope,key):
        ne._key(key);require(ne.fields(envelope,('schema','challenge','posture','reason_sha256','signature')) and envelope['schema']==SCHEMA and ne.digest_ok(envelope['reason_sha256']) and ne.digest_ok(envelope['signature']),'invalid signed admission envelope')
        c=validate_challenge(envelope['challenge']);posture=envelope['posture']
        require(c['action']!='revoke' or posture is None,'revocation takes no posture')
        expected=hmac.new(key,ne.canonical({k:v for k,v in envelope.items() if k!='signature'}),hashlib.sha256).hexdigest();require(hmac.compare_digest(expected,envelope['signature']),'admission signature rejected')
        with self.registry.tx():
            now=self.registry._now();row=self.registry.db.execute('SELECT * FROM admission_challenges WHERE nonce=?',(c['nonce'],)).fetchone()
            require(row is not None and row['consumed']==0 and row['body']==ne.canonical(c).decode() and c['issued_at']<=now<=c['expires_at'],'admission challenge expired/replayed/mismatched')
            current=self._current(c['node_id']);require(current['revision']==c['revision'] and current['plan_sha256']==c['plan_sha256'] and c['policy_sha256']==self.policy_sha and c['prior_event']==self._current_event(c['node_id']),'inventory, policy or prior admission decision changed')
            if c['action']=='approve':
                if posture is not None:require(type(posture) is dict and ne.bounded_int(posture.get('observed_at'),c['issued_at'],now),'posture not collected for current challenge')
                evaluation=evaluate_posture(json.loads(current['report']),self.policy,posture,now);require(evaluation['passed'],'reviewed posture checks did not pass');expiry=evaluation['expires_at']
            else:evaluation={'passed':False,'checks':{'explicit_revocation':True},'physical_hardware_proven':False,'eligible_for_scheduling':False};expiry=now
            event=uuid.uuid4().hex;self.registry.db.execute('INSERT INTO admission_events VALUES(?,?,?,?,?,?,?,?,?,?,?)',(event,c['node_id'],c['revision'],c['plan_sha256'],self.policy_sha,c['action'],c['operator'],now,expiry,envelope['reason_sha256'],ne.canonical(evaluation).decode()))
            self.registry.db.execute('INSERT INTO current_admission VALUES(?,?) ON CONFLICT(node_id) DO UPDATE SET event_id=excluded.event_id',(c['node_id'],event));self.registry.db.execute('UPDATE admission_challenges SET consumed=1 WHERE nonce=?',(c['nonce'],))
            return self._status(c['node_id'],now)
    def _status(self,node,now):
        current=self._current(node);r=self.registry.db.execute('SELECT e.* FROM current_admission c JOIN admission_events e ON c.event_id=e.id WHERE c.node_id=?',(node,)).fetchone()
        result={'node_id':node,'revision':current['revision'],'plan_sha256':current['plan_sha256'],'eligible_for_controlled_trial':False,'eligible_for_scheduling':False,'physical_hardware_proven':False,'state':'awaiting_review'}
        if r is None:return result
        result.update(operator=r['operator'],approved_at=r['ts'],expires_at=r['expires_at'],evaluation=json.loads(r['evaluation']))
        if r['action']=='revoke':result['state']='revoked'
        elif current['revision']!=r['revision'] or current['plan_sha256']!=r['plan_sha256'] or self.policy_sha!=r['policy_sha256']:result['state']='revision_changed'
        elif not r['ts']<=now<=r['expires_at']:result['state']='expired'
        else:result.update(state='controlled_trial_approved',eligible_for_controlled_trial=True)
        return result
    def snapshot(self):
        with self.registry.lock:
            now=self.registry._now();nodes=[self._status(x[0],now) for x in self.registry.db.execute('SELECT node_id FROM current_nodes ORDER BY node_id')]
            return {'scope':'CONTROLLED_TRIAL_ELIGIBILITY_ONLY','nodes':nodes,'physical_hardware_proven':False,'eligible_for_scheduling':False}

# A name allowlist is an inventory screening rule, not hardware SKU/driver or
# commercial rights proof. Distinct physical UUID and runtime acceptance remain.
MAINSTREAM=re.compile(r'^(?:NVIDIA\s+)?(?:A100|A800|A30|A40|H100|H800|H200|H20|L40S|L40|L4|L20|B100|B200|B300|GB200|GB300)(?:\b|[-_])',re.I)

def fleet_domains(inventory,topology,expected,required_survivors):
    require(ne.bounded_int(expected,1,128) and expected in (1,2,8,128),'acceptance stages are 1, 2, 8 and 128 devices')
    require(ne.bounded_int(required_survivors,0,expected),'invalid surviving-capacity target')
    counts={'node':{},'rack':{},'power':{}};seen=set();nodes=set();models={}
    require(type(inventory) is dict and type(inventory.get('nodes')) is list and 1<=len(inventory['nodes'])<=128 and type(topology) is dict and type(inventory.get('simulation_only',False)) is bool,'invalid bounded fleet inventory')
    for n in inventory['nodes']:
        node=n['node'];require(ne.node_ok(node) and node not in nodes and node in topology,'missing/duplicate node topology');nodes.add(node)
        t=topology[node];require(ne.fields(t,('rack','power')) and ne.actor_ok(t['rack']) and ne.actor_ok(t['power']),'reviewed rack and independent power domain required')
        for d in n['observed']:
            u=d['uuid'].lower();model=d.get('model');require(re.fullmatch(r'gpu-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',u) and u not in seen and type(model) is str and MAINSTREAM.match(model) and type(d.get('total_mib')) is int and d['total_mib']>0 and str(d.get('mig','')).lower() in ne.MIG_OK,'invalid/duplicate/non-mainstream GPU or MIG inventory');require(inventory.get('simulation_only',False) or not re.search(r'simulat|fixture|demo',model,re.I),'synthetic model cannot enter observed fleet scope');seen.add(u);models[model]=models.get(model,0)+1
            for key,value in (('node',node),('rack',t['rack']),('power',t['power'])):counts[key][value]=counts[key].get(value,0)+1
    require(len(seen)==expected and set(topology)==nodes,'fleet cardinality/topology differs from selected stage')
    domains={k:{'domains':v,'largest_domain':max(v.values()),'minimum_survivors_after_single_domain_failure':expected-max(v.values()),'target_met':expected-max(v.values())>=required_survivors} for k,v in counts.items()}
    return {'expected_cards':expected,'distinct_uuid_count':len(seen),'models':models,'required_survivors':required_survivors,'failure_domain_capacity':domains,'survivor_target_met':all(x['target_met'] for x in domains.values()),'physical_hardware_proven':False}

def fleet_offline(inventory,topology,expected,required_survivors,summary=None,before=None,after=None,submitted=None):
    domains=fleet_domains(inventory,topology,expected,required_survivors)
    result={'scope':'OFFLINE_SIMULATION_ONLY' if inventory.get('simulation_only') else 'OFFLINE_OPERATOR_OBSERVATION_ONLY','domains':domains,'hardware_execution_observed':False,'physical_hardware_proven':False,'eligible_for_scheduling':False}
    if any(x is not None for x in (before,after,submitted)):require(summary is not None and not inventory.get('simulation_only'),'completion consistency requires reviewed observed summary')
    if summary is not None and not inventory.get('simulation_only'):
        result['inventory_consistency']=inventory_gate(summary,inventory,expected)
        if before is not None or after is not None or submitted is not None:
            require(before is not None and after is not None and submitted is not None,'completion evidence requires all fields')
            result['offline_completion_consistency']=compare_completions(before,after,result['inventory_consistency']['workers'],submitted)
    return result


def fleet_simulation(expected,cards_per_node=8,nodes_per_rack=4,required_survivors=0):
    require(expected in (1,2,8,128) and type(expected) is int and ne.bounded_int(cards_per_node,1,16) and ne.bounded_int(nodes_per_rack,1,16),'invalid simulation scale/topology')
    inventory={'simulation_only':True,'nodes':[]};topology={}
    for i in range(expected):
        idx=i//cards_per_node;node=f'sim-node-{idx:03}'
        if node not in topology:
            topology[node]={'rack':f'sim-rack-{idx//nodes_per_rack:03}','power':f'sim-power-{idx//nodes_per_rack:03}'};inventory['nodes'].append({'node':node,'observed':[]})
        inventory['nodes'][-1]['observed'].append({'uuid':'GPU-'+str(uuid.UUID(int=i+1)),'model':'NVIDIA H100 SIMULATED','total_mib':81920,'mig':'disabled'})
    return fleet_offline(inventory,topology,expected,required_survivors)

def fleet_file(path):
    with Path(path).open('rb') as f:raw=f.read(4*1024*1024+1)
    require(len(raw)<=4*1024*1024,'fleet evidence exceeds bound')
    def pairs(items):
        out={}
        for k,v in items:
            require(k not in out,'duplicate fleet JSON key');out[k]=v
        return out
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=lambda _:(_ for _ in ()).throw(ne.EnrollmentError('nonfinite fleet evidence')))

def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='action',required=True)
    q=s.add_parser('observe-k8s');q.add_argument('--context',required=True);q.add_argument('--node',required=True)
    for action in ('challenge','register','status'):
        q=s.add_parser(action);q.add_argument('--registry',required=True);q.add_argument('--policy')
        if action=='challenge':q.add_argument('--node',required=True);q.add_argument('--revision',required=True,type=int);q.add_argument('--decision',choices=['approve','revoke'],required=True);q.add_argument('--operator',required=True)
        if action=='register':q.add_argument('--envelope',required=True);q.add_argument('--operator',required=True);q.add_argument('--key-env',required=True);q.add_argument('--confirm-trusted-coordinator',required=True,action='store_true')
    q=s.add_parser('sign');q.add_argument('--challenge',required=True);q.add_argument('--posture');q.add_argument('--reason',required=True);q.add_argument('--key-env',required=True);q.add_argument('--confirm-reviewed-decision',required=True,action='store_true')
    q=s.add_parser('fleet-simulate');q.add_argument('--expected',required=True,type=int);q.add_argument('--cards-per-node',type=int,default=8);q.add_argument('--nodes-per-rack',type=int,default=4);q.add_argument('--required-survivors',type=int,default=0)
    q=s.add_parser('fleet-check');q.add_argument('--inventory',required=True);q.add_argument('--topology',required=True);q.add_argument('--expected',required=True,type=int);q.add_argument('--required-survivors',required=True,type=int);q.add_argument('--summary');q.add_argument('--before');q.add_argument('--after');q.add_argument('--submitted',type=int)
    q=s.add_parser('fleet-live');q.add_argument('--inventory',required=True);q.add_argument('--topology',required=True);q.add_argument('--expected',required=True,type=int);q.add_argument('--required-survivors',required=True,type=int);q.add_argument('--hub',required=True);q.add_argument('--ca');q.add_argument('--admin-env',required=True);q.add_argument('--tenant-env',required=True);q.add_argument('--confirm-isolated-test-cluster',action='store_true',required=True)
    a=p.parse_args()
    try:
        if a.action=='observe-k8s':result=collect_kube_posture(a.context,a.node)
        elif a.action=='sign':result=sign_decision(ne.read_json(a.challenge),ne.read_json(a.posture) if a.posture else None,a.reason,ne.key_from_env(a.key_env))
        elif a.action=='fleet-simulate':result=fleet_simulation(a.expected,a.cards_per_node,a.nodes_per_rack,a.required_survivors)
        elif a.action=='fleet-check':result=fleet_offline(fleet_file(a.inventory),fleet_file(a.topology),a.expected,a.required_survivors,fleet_file(a.summary) if a.summary else None,fleet_file(a.before) if a.before else None,fleet_file(a.after) if a.after else None,a.submitted)
        elif a.action=='fleet-live':
            inventory=fleet_file(a.inventory);require(not inventory.get('simulation_only'),'simulation inventory cannot execute real acceptance');domains=fleet_domains(inventory,fleet_file(a.topology),a.expected,a.required_survivors);require(domains['survivor_target_met'],'failure-domain survivor target unmet');admin=os.environ.get(a.admin_env);tenant=os.environ.get(a.tenant_env);require(bool(admin) and bool(tenant) and admin!=tenant,'separate reviewed admin and tenant credentials required');evidence=accept(HTTP(a.hub,a.ca),inventory,a.expected,admin,tenant)
            result={'scope':'LIVE_REVIEWED_GATEWAY_REPORTED_EXECUTION','domains':domains,'acceptance':evidence,'hardware_execution_observed':bool(evidence.get('pass_reference_and_coverage')),'physical_hardware_proven':False,'eligible_for_scheduling':False}
        else:
            if a.action=='status':require(Path(a.registry).is_file(),'registry does not exist')
            with ne.EnrollmentRegistry(a.registry) as registry:
                controller=NodeAdmission(registry,ne.read_json(a.policy) if a.policy else None)
                if a.action=='challenge':result=controller.issue(a.node,a.revision,a.decision,a.operator)
                elif a.action=='register':envelope=ne.read_json(a.envelope);require(envelope['challenge']['operator']==a.operator,'operator key binding mismatch');result=controller.transition(envelope,ne.key_from_env(a.key_env))
                else:result=controller.snapshot()
        print(json.dumps(result,indent=2))
        if a.action in ('fleet-simulate','fleet-check','fleet-live'):
            if not result['domains']['survivor_target_met']:return 2
            if 'inventory_consistency' in result and not result['inventory_consistency']['eligible']:return 2
            if 'offline_completion_consistency' in result and not all(result['offline_completion_consistency'][k] for k in ('all_workers_completed','delta_matches_jobs')):return 2
            if a.action=='fleet-live' and not result['hardware_execution_observed']:return 2
        return 0
    except (ValueError,OSError,TypeError,KeyError,OverflowError)+ne.SQLITE_ERRORS:
        print(json.dumps({'status':'REJECTED_OR_UNVERIFIED','physical_hardware_proven':False,'eligible_for_scheduling':False}),file=__import__('sys').stderr);return 2
if __name__=='__main__':raise SystemExit(main())

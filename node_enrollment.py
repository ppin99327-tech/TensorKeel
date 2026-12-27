"""Read-only NVIDIA node discovery and operator-reviewed enrollment.

No driver installation, SSH, Kubernetes mutation, credential export, automatic
scheduling or claim of hardware attestation. A signed report is a reviewed
observation; a VM/unknown source never proves underlying physical hardware.
"""
from __future__ import annotations
import argparse,contextlib,csv,hashlib,hmac,json,os,re,secrets,selectors,shutil,stat,subprocess,sys,time,uuid
from pathlib import Path
from sqlite_security import sqlite3,SQLITE_ENABLED
SQLITE_ERRORS=(sqlite3.Error,) if SQLITE_ENABLED else ()

REPORT='gf-node-report-v1';CHALLENGE='gf-node-challenge-v1';ENVELOPE='gf-node-enrollment-v1'
MAX_REPORT=128*1024;MAX_CMD=256*1024;MAX_DEVICES=16;MAX_NODES=128;TTL=120
NODE=re.compile(r'[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?')
ACTOR=re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,63}')
UUID=re.compile(r'GPU-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}')
PCI=re.compile(r'([0-9a-fA-F]{4,8}):([0-9a-fA-F]{2}):([0-9a-fA-F]{2})\.([0-7])')
DRIVER=re.compile(r'[0-9]+(?:\.[0-9]+){1,3}')
DIGEST=re.compile(r'[0-9a-f]{64}')
IFACE=re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,31}')
MIG_OK={'disabled','n/a','[n/a]','not supported','[not supported]'}
QUERY='--query-gpu=uuid,name,memory.total,mig.mode.current,pci.bus_id,driver_version'
GPU_FORMAT='--format=csv,noheader,nounits'
NODE_JSONPATH='{.metadata.uid}{"\\t"}{.status.allocatable.nvidia\\.com/gpu}{"\\n"}'
PODS_JSONPATH='{range .items[*]}{.status.phase}{"\\t"}{range .spec.containers[*]}{.resources.requests.nvidia\\.com/gpu}{","}{.resources.limits.nvidia\\.com/gpu}{";"}{end}{"\\t"}{range .spec.initContainers[*]}{.resources.requests.nvidia\\.com/gpu}{","}{.resources.limits.nvidia\\.com/gpu}{";"}{end}{"\\n"}{end}'

class EnrollmentError(ValueError):pass


def require(ok,message):
    if not ok:raise EnrollmentError(message)


def canonical(value):
    try:b=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=True,allow_nan=False).encode('ascii')
    except (TypeError,ValueError,OverflowError,RecursionError):raise EnrollmentError('invalid enrollment JSON') from None
    require(len(b)<=MAX_REPORT,'enrollment message exceeds size limit')
    return b


def bounded_int(x,lo,hi):return type(x) is int and lo<=x<=hi

def fields(x,names):return type(x) is dict and set(x)==set(names)
def node_ok(x):return type(x) is str and bool(NODE.fullmatch(x)) and all(re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?',part) for part in x.split('.'))
def actor_ok(x):return type(x) is str and bool(ACTOR.fullmatch(x))
def digest_ok(x):return type(x) is str and bool(DIGEST.fullmatch(x))
def clean_text(x,limit):return type(x) is str and 1<=len(x)<=limit and all(32<=ord(c)<127 for c in x)


def run_bounded(args,timeout=8,limit=MAX_CMD,allowed=(0,),kube=False):
    """Read at most limit stdout bytes; no shell, no inherited sensitive output."""
    env={'PATH':os.environ.get('PATH','/usr/bin:/bin'),'LC_ALL':'C'}
    if kube:
        # Existing configured kubectl credentials are used by kubectl itself;
        # never read/export KubeConfig contents or credential output ourselves.
        for n in ('HOME','KUBECONFIG','SSL_CERT_FILE','SSL_CERT_DIR','HTTPS_PROXY','HTTP_PROXY','NO_PROXY'):
            if n in os.environ:env[n]=os.environ[n]
    try:p=subprocess.Popen(list(args),stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,env=env,start_new_session=True)
    except OSError:raise EnrollmentError('required discovery command unavailable') from None
    out=bytearray();deadline=time.monotonic()+timeout
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(p.stdout,selectors.EVENT_READ)
            while True:
                left=deadline-time.monotonic()
                if left<=0 or not sel.select(left):raise EnrollmentError('discovery command timed out')
                data=os.read(p.stdout.fileno(),min(16384,limit+1-len(out)))
                if not data:break
                out.extend(data);require(len(out)<=limit,'discovery command output exceeds limit')
        left=max(0.001,deadline-time.monotonic())
        try:code=p.wait(timeout=left)
        except subprocess.TimeoutExpired:raise EnrollmentError('discovery command timed out') from None
        require(code in allowed,'discovery command failed')
        try:return out.decode('utf-8','strict'),code
        except UnicodeError:raise EnrollmentError('invalid discovery output') from None
    finally:
        if p.poll() is None:
            import signal
            with contextlib.suppress(ProcessLookupError):os.killpg(p.pid,signal.SIGKILL)
            p.wait(timeout=3)
        if p.stdout:p.stdout.close()


def parse_gpus(raw,node):
    rows=list(csv.reader(raw.splitlines(),skipinitialspace=True));require(1<=len(rows)<=MAX_DEVICES,'no GPU or per-node inventory exceeds supported device count')
    base=[];meta={};seen_pci=set()
    for row in rows:
        require(len(row)==6,'invalid GPU inventory columns');u,model,vram,mig,pci,driver=(x.strip() for x in row)
        match=PCI.fullmatch(pci);require(match is not None and DRIVER.fullmatch(driver) is not None and clean_text(model,128),'invalid PCI, driver or model inventory')
        normalized=f'{int(match[1],16):08x}:{match[2].lower()}:{match[3].lower()}.{match[4]}'
        require(normalized not in seen_pci,'duplicate PCI GPU location');seen_pci.add(normalized)
        try:key='GPU-'+str(uuid.UUID(u[4:]))
        except (ValueError,TypeError):raise EnrollmentError('invalid NVIDIA UUID') from None
        require(key not in meta,'duplicate GPU UUID');meta[key]=(normalized,driver)
        base.append((u,model,vram,mig))
    # Existing inventory parser enforces UUID, MIG and positive VRAM.
    import io
    buf=io.StringIO();csv.writer(buf).writerows(base)
    from deploy.collect_node import parse as parse_existing
    try:old=parse_existing(buf.getvalue(),node)
    except (ValueError,TypeError,OverflowError):raise EnrollmentError('invalid NVIDIA UUID, MIG or VRAM inventory') from None
    out=[]
    for item in old['observed']:
        pci,driver=meta[item['uuid']];out.append({**item,'mig':item['mig'].lower(),'pci_bus_id':pci,'driver_version':driver})
    return sorted(out,key=lambda x:x['uuid'])


def virtualization(runner=run_bounded):
    try:
        c,code=runner(['systemd-detect-virt','--container'],timeout=3,limit=128,allowed=(0,1))
        if code==0:return 'container_observation'
        v,code=runner(['systemd-detect-virt','--vm'],timeout=3,limit=128,allowed=(0,1))
        if code==0:return 'virtual_machine'
        if c.strip()=='none' and v.strip()=='none':return 'bare_metal_candidate'
    except EnrollmentError:pass
    return 'unknown'


def read_small(path,limit=512):
    try:
        with Path(path).open('rb') as f:b=f.read(limit+1)
        return b.decode('ascii') if len(b)<=limit else None
    except (OSError,UnicodeError):return None


def local_host_facts():
    raw=read_small('/proc/meminfo',16384);require(raw is not None,'Linux RAM inventory unavailable')
    mem={}
    for line in raw.splitlines():
        m=re.fullmatch(r'(MemTotal|MemAvailable):\s+([0-9]+)\s+kB',line)
        if m:mem[m[1]]=int(m[2])//1024
    require('MemTotal' in mem and 'MemAvailable' in mem and 0<=mem['MemAvailable']<=mem['MemTotal'],'Linux RAM inventory incomplete')
    disk=shutil.disk_usage('/');net=[]
    try:items=sorted(Path('/sys/class/net').iterdir(),key=lambda p:p.name)
    except OSError:raise EnrollmentError('Linux network inventory unavailable') from None
    require(len(items)<=128,'network inventory exceeds supported interface count')
    for i in items:
        require(IFACE.fullmatch(i.name) is not None,'unsupported Linux interface name')
        # Interface names that embed a MAC are redacted; no IP/MAC/address or
        # DNS discovery is performed. The interface is not a routing instruction.
        name='mac-named-'+str(len(net)) if re.fullmatch(r'enx[0-9a-fA-F]{12}',i.name) else i.name
        state=(read_small(i/'operstate') or 'unknown').strip();mtu=(read_small(i/'mtu') or '').strip();speed=(read_small(i/'speed') or '').strip()
        net.append({'name':name,'state':state if state in {'up','down','unknown','dormant','notpresent','lowerlayerdown','testing'} else 'unknown','mtu':int(mtu) if mtu.isdigit() and len(mtu)<=7 else None,'speed_mbps':int(speed) if speed.isdigit() and len(speed)<=9 else None})
    return {'ram_total_mib':mem['MemTotal'],'ram_available_mib':mem['MemAvailable'],'disk_total_mib':disk.total//(1024*1024),'disk_free_mib':disk.free//(1024*1024),'logical_cpus':os.cpu_count() or 0,'network':net}


def _gpu_quantity(s):
    require(s=='' or re.fullmatch(r'[0-9]{1,5}',s) is not None,'unsupported Kubernetes GPU quantity')
    return int(s or '0')


def _container_requests(s):
    if not s:return []
    require(s.endswith(';'),'invalid Kubernetes container resource output')
    out=[]
    for pair in s[:-1].split(';'):
        x=pair.split(',');require(len(x)==2,'invalid Kubernetes GPU resource output');out.append(max(_gpu_quantity(x[0]),_gpu_quantity(x[1])))
    return out


def observe_kubernetes(context,node,runner=run_bounded):
    require(node_ok(node) and clean_text(context,256) and not context.startswith('-'),'explicit valid Kubernetes context and node required')
    prefix=['kubectl','--context='+context,'--request-timeout=5s']
    raw,_=runner(prefix+['get','node',node,'-o','jsonpath='+NODE_JSONPATH],timeout=8,limit=1024,kube=True)
    parts=raw.rstrip('\n').split('\t');require(len(parts)==2,'invalid Kubernetes node observation')
    try:uid=str(uuid.UUID(parts[0]))
    except ValueError:raise EnrollmentError('invalid Kubernetes node UID') from None
    alloc=_gpu_quantity(parts[1]);raw,_=runner(prefix+['get','pods','--all-namespaces','--field-selector=spec.nodeName='+node,'-o','jsonpath='+PODS_JSONPATH],timeout=10,limit=MAX_CMD,kube=True)
    total=active=gpu_pods=hint=0
    for line in raw.splitlines():
        p=line.split('\t');require(len(p)==3 and p[0] in {'Pending','Running','Succeeded','Failed','Unknown'},'invalid Kubernetes pod observation')
        total+=1;require(total<=10000,'pod inventory exceeds limit')
        req=_container_requests(p[1]);init=_container_requests(p[2])
        if p[0] not in {'Succeeded','Failed'}:
            active+=1;n=max(sum(req),max(init,default=0))
            if n:gpu_pods+=1;hint+=n
    return {'context_sha256':hashlib.sha256(context.encode()).hexdigest(),'node_uid':uid,'allocatable_gpu':alloc,'pod_summary':{'total':total,'active':active,'active_gpu_pods':gpu_pods,'active_gpu_request_hint':hint}}


def collect_host(node_id,revision,*,kube_context=None,runner=run_bounded,host_facts=local_host_facts,clock=time.time):
    require(node_ok(node_id) and bounded_int(revision,1,2**31-1),'invalid node or revision')
    require(sys.platform.startswith('linux'),'Linux host discovery required')
    raw,_=runner(['nvidia-smi',QUERY,GPU_FORMAT],timeout=8,limit=32768)
    devices=parse_gpus(raw,node_id)
    raw,_=runner(['ps','-eo','comm='],timeout=4,limit=MAX_CMD)
    mps=any(k.startswith('CUDA_MPS_') for k in os.environ) or any(x.strip().startswith('nvidia-cuda-mp') for x in raw.splitlines())
    cuda=None
    try:
        raw,_=runner(['nvidia-smi','--version'],timeout=4,limit=4096)
        match=re.search(r'(?im)^\s*CUDA Version\s*:\s*([0-9]+\.[0-9]+)\s*$',raw)
        if match:cuda=match[1]
    except EnrollmentError:pass
    report={'schema':REPORT,'node_id':node_id,'revision':revision,'collected_at':int(clock()),'virtualization':virtualization(runner),'host':host_facts(),'devices':devices,'cuda_driver_max_version':cuda,'mps_detected':bool(mps)}
    if kube_context is not None:report['kubernetes']=observe_kubernetes(kube_context,node_id,runner)
    validate_report(report,for_enrollment=False)
    return report


def validate_report(r,for_enrollment=True):
    base={'schema','node_id','revision','collected_at','virtualization','host','devices','cuda_driver_max_version','mps_detected'}
    require(type(r) is dict and set(r) in (base,base|{'kubernetes'}) and r['schema']==REPORT and node_ok(r['node_id']) and bounded_int(r['revision'],1,2**31-1) and bounded_int(r['collected_at'],1,2**53),'invalid node report envelope')
    require(r['virtualization'] in ('bare_metal_candidate','virtual_machine','container_observation','unknown') and type(r['mps_detected']) is bool and (r['cuda_driver_max_version'] is None or type(r['cuda_driver_max_version']) is str and bool(re.fullmatch(r'[0-9]+\.[0-9]+',r['cuda_driver_max_version']))),'invalid host mode or CUDA version')
    if for_enrollment:require(not r['mps_detected'] and r['virtualization']!='container_observation','MPS or container-only GPU inventory cannot enroll')
    h=r['host'];require(fields(h,('ram_total_mib','ram_available_mib','disk_total_mib','disk_free_mib','logical_cpus','network')),'invalid host facts')
    require(bounded_int(h['ram_total_mib'],1,2**40) and bounded_int(h['ram_available_mib'],0,h['ram_total_mib']) and bounded_int(h['disk_total_mib'],1,2**40) and bounded_int(h['disk_free_mib'],0,h['disk_total_mib']) and bounded_int(h['logical_cpus'],1,65536),'invalid host capacity facts')
    net=h['network'];require(type(net) is list and len(net)<=128,'invalid network facts');names=set()
    for n in net:
        require(fields(n,('name','state','mtu','speed_mbps')) and type(n['name']) is str and bool(IFACE.fullmatch(n['name'])) and n['name'] not in names and n['state'] in ('up','down','unknown','dormant','notpresent','lowerlayerdown','testing') and (n['mtu'] is None or bounded_int(n['mtu'],1,1000000)) and (n['speed_mbps'] is None or bounded_int(n['speed_mbps'],0,10**8)),'invalid network fact');names.add(n['name'])
    devices=r['devices'];require(type(devices) is list and 1<=len(devices)<=MAX_DEVICES,'invalid NVIDIA device inventory');uuids=set();pcis=set()
    for d in devices:
        require(fields(d,('uuid','model','total_mib','mig','pci_bus_id','driver_version')) and type(d['uuid']) is str and bool(UUID.fullmatch(d['uuid'])) and d['uuid'] not in uuids and clean_text(d['model'],128) and bounded_int(d['total_mib'],1,1048576) and type(d['mig']) is str and d['mig'] in MIG_OK and type(d['pci_bus_id']) is str and bool(re.fullmatch(r'[0-9a-f]{8}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]',d['pci_bus_id'])) and d['pci_bus_id'] not in pcis and type(d['driver_version']) is str and bool(DRIVER.fullmatch(d['driver_version'])),'invalid NVIDIA device, MIG, PCI or driver facts');uuids.add(d['uuid']);pcis.add(d['pci_bus_id'])
    if 'kubernetes' in r:
        k=r['kubernetes'];require(fields(k,('context_sha256','node_uid','allocatable_gpu','pod_summary')) and digest_ok(k['context_sha256']) and bounded_int(k['allocatable_gpu'],0,65535),'invalid Kubernetes observation')
        try:require(str(uuid.UUID(k['node_uid']))==k['node_uid'],'invalid Kubernetes node UID')
        except (ValueError,TypeError,AttributeError):raise EnrollmentError('invalid Kubernetes node UID') from None
        p=k['pod_summary'];require(fields(p,('total','active','active_gpu_pods','active_gpu_request_hint')) and bounded_int(p['total'],0,10000) and bounded_int(p['active'],0,p['total']) and bounded_int(p['active_gpu_pods'],0,p['active']) and bounded_int(p['active_gpu_request_hint'],0,10**9),'invalid Kubernetes pod summary')
        if for_enrollment:require(k['allocatable_gpu']==len(devices),'Kubernetes GPU allocatable differs from observed UUID inventory')
    canonical(r);return r


def _key(key):
    require(type(key) is bytes and 32<=len(key)<=128,'trusted operator HMAC key must be 32..128 bytes')
    return key


def key_from_env(name):
    value=os.environ.get(name,'')
    require(re.fullmatch(r'[0-9a-fA-F]{64,256}',value) is not None and len(value)%2==0,'trusted key environment must contain 32..128 random bytes in hex')
    return bytes.fromhex(value)


def validate_challenge(c):
    require(fields(c,('schema','node_id','revision','operator','nonce','issued_at','expires_at')) and c['schema']==CHALLENGE and node_ok(c['node_id']) and bounded_int(c['revision'],1,2**31-1) and actor_ok(c['operator']) and digest_ok(c['nonce']) and bounded_int(c['issued_at'],1,2**53) and type(c['expires_at']) is int and c['expires_at']==c['issued_at']+TTL,'invalid enrollment challenge')
    return c


def sign_report(report,challenge,key):
    validate_report(report);validate_challenge(challenge);_key(key)
    require(report['node_id']==challenge['node_id'] and report['revision']==challenge['revision'] and challenge['issued_at']<=report['collected_at']<=challenge['expires_at'],'report not bound to challenge or collected outside window')
    content={'schema':ENVELOPE,'challenge':challenge,'report':report}
    return {**content,'signature':hmac.new(key,canonical(content),hashlib.sha256).hexdigest()}


class EnrollmentRegistry:
    """Local durable coordinator registry; one owner, trusted operator keys.

    Never accept a caller-selected secret as the verification key. Use local
    coordinator/operator key configuration keyed by challenge.operator.
    """
    def __init__(self,path,clock=time.time):
        import threading
        require(SQLITE_ENABLED,"local enrollment registry unavailable in PostgreSQL-only runtime")
        self.path=Path(path).absolute();self.clock=clock;self.lock=threading.RLock()
        parent=self.path.parent.stat();require(parent.st_uid==os.geteuid() and not parent.st_mode&0o022,'registry requires operator-owned non-writable parent directory')
        try:
            fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,0o600);os.close(fd)
        except FileExistsError:pass
        st=self.path.lstat();require(stat.S_ISREG(st.st_mode) and st.st_uid==os.geteuid() and not st.st_mode&0o077,'registry must be private regular file owned by operator')
        self.db=sqlite3.connect(str(self.path),timeout=5,isolation_level=None,check_same_thread=False);self.db.row_factory=sqlite3.Row
        try:
            self.db.execute('PRAGMA trusted_schema=OFF')
            self.db.execute('PRAGMA foreign_keys=ON')
            self.db.executescript('''
CREATE TABLE IF NOT EXISTS challenges(nonce TEXT PRIMARY KEY,node_id TEXT NOT NULL,revision INTEGER NOT NULL,operator TEXT NOT NULL,issued_at INTEGER NOT NULL,expires_at INTEGER NOT NULL,consumed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS plans(node_id TEXT NOT NULL,revision INTEGER NOT NULL,operator TEXT NOT NULL,registered_at INTEGER NOT NULL,plan_sha256 TEXT NOT NULL,report TEXT NOT NULL,PRIMARY KEY(node_id,revision));
CREATE TABLE IF NOT EXISTS current_nodes(node_id TEXT PRIMARY KEY,revision INTEGER NOT NULL,plan_sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS active_devices(uuid TEXT PRIMARY KEY,node_id TEXT NOT NULL);
''')
        except BaseException:self.db.close();raise
    @contextlib.contextmanager
    def tx(self):
        with self.lock:
            self.db.execute('BEGIN IMMEDIATE')
            try:yield;self.db.execute('COMMIT')
            except BaseException:self.db.execute('ROLLBACK');raise
    def close(self):self.db.close()
    def __enter__(self):return self
    def __exit__(self,*_):self.close()
    def _now(self):return int(self.clock())
    def _revision(self,node):
        row=self.db.execute('SELECT revision FROM current_nodes WHERE node_id=?',(node,)).fetchone()
        return int(row[0])+1 if row else 1
    def issue(self,node_id,revision,operator):
        require(node_ok(node_id) and bounded_int(revision,1,2**31-1) and actor_ok(operator),'invalid enrollment challenge request')
        with self.tx():
            now=self._now();require(revision==self._revision(node_id),'expected next immutable node revision')
            self.db.execute('DELETE FROM challenges WHERE expires_at<?',(now,))
            require(self.db.execute('SELECT COUNT(*) FROM challenges WHERE consumed=0').fetchone()[0]<MAX_NODES*4,'enrollment challenge capacity reached')
            nonce=secrets.token_hex(32)
            self.db.execute('INSERT INTO challenges VALUES(?,?,?,?,?,?,0)',(nonce,node_id,revision,operator,now,now+TTL))
            return {'schema':CHALLENGE,'node_id':node_id,'revision':revision,'operator':operator,'nonce':nonce,'issued_at':now,'expires_at':now+TTL}
    def register(self,envelope,key):
        # Verification key is resolved by trusted coordinator, never read from
        # envelope. Caller must also bind operator identity to this key.
        _key(key);require(fields(envelope,('schema','report','challenge','signature')) and envelope['schema']==ENVELOPE and digest_ok(envelope['signature']),'invalid signed enrollment envelope')
        r=envelope['report'];c=envelope['challenge'];validate_report(r);validate_challenge(c)
        expected=sign_report(r,c,key)['signature'];require(hmac.compare_digest(expected,envelope['signature']),'enrollment signature rejected')
        with self.tx():
            now=self._now();row=self.db.execute('SELECT * FROM challenges WHERE nonce=?',(c['nonce'],)).fetchone()
            require(row is not None and row['consumed']==0 and all(row[k]==c[k] for k in ('node_id','revision','operator','issued_at','expires_at')) and c['issued_at']<=now<=c['expires_at'] and c['issued_at']<=r['collected_at']<=now+5 and now-r['collected_at']<=TTL,'challenge expired, replayed or mismatched')
            require(r['revision']==self._revision(r['node_id']),'stale or conflicting node revision')
            active=self.db.execute('SELECT COUNT(*) FROM current_nodes').fetchone()[0]
            existing=self.db.execute('SELECT 1 FROM current_nodes WHERE node_id=?',(r['node_id'],)).fetchone()
            require(bool(existing) or active<MAX_NODES,'node inventory capacity reached')
            # A UUID can belong to only one active node inventory; no silent
            # transfer or reclamation of a different node device.
            for d in r['devices']:
                old=self.db.execute('SELECT node_id FROM active_devices WHERE uuid=?',(d['uuid'],)).fetchone()
                require(not old or old[0]==r['node_id'],'GPU UUID already enrolled on another node')
            if 'kubernetes' in r:
                k=r['kubernetes']
                for old in self.db.execute('SELECT p.report FROM current_nodes c JOIN plans p ON p.node_id=c.node_id AND p.revision=c.revision WHERE c.node_id!=?',(r['node_id'],)):
                    previous=json.loads(old[0]).get('kubernetes')
                    require(not previous or (previous['context_sha256'],previous['node_uid'])!=(k['context_sha256'],k['node_uid']),'Kubernetes node identity already enrolled under another node ID')
            old_count=self.db.execute('SELECT COUNT(*) FROM active_devices WHERE node_id!=?',(r['node_id'],)).fetchone()[0]
            require(old_count+len(r['devices'])<=128,'enrolled GPU count exceeds 128-card design ceiling')
            data=canonical(r);plan=hashlib.sha256(data).hexdigest()
            self.db.execute('INSERT INTO plans VALUES(?,?,?,?,?,?)',(r['node_id'],r['revision'],c['operator'],now,plan,data.decode('ascii')))
            self.db.execute('INSERT INTO current_nodes VALUES(?,?,?) ON CONFLICT(node_id) DO UPDATE SET revision=excluded.revision,plan_sha256=excluded.plan_sha256',(r['node_id'],r['revision'],plan))
            self.db.execute('DELETE FROM active_devices WHERE node_id=?',(r['node_id'],))
            self.db.executemany('INSERT INTO active_devices VALUES(?,?)',[(d['uuid'],r['node_id']) for d in r['devices']])
            self.db.execute('UPDATE challenges SET consumed=1 WHERE nonce=?',(c['nonce'],))
        return {'status':'REGISTERED_REVIEWED_INVENTORY_ONLY','node_id':r['node_id'],'revision':r['revision'],'plan_sha256':plan,'device_count':len(r['devices']),'physical_hardware_proven':False,'eligible_for_scheduling':False}
    def snapshot(self):
        with self.lock:
            rows=self.db.execute('SELECT p.* FROM current_nodes c JOIN plans p ON p.node_id=c.node_id AND p.revision=c.revision ORDER BY p.node_id').fetchall()
            nodes=[{'node_id':r['node_id'],'revision':r['revision'],'operator':r['operator'],'registered_at':r['registered_at'],'plan_sha256':r['plan_sha256'],'report':json.loads(r['report']),'eligible_for_scheduling':False,'physical_hardware_proven':False} for r in rows]
            return {'scope':'REVIEWED_NODE_INVENTORY_NOT_SCHEDULED','nodes':nodes,'total_devices':sum(len(n['report']['devices']) for n in nodes),'physical_hardware_proven':False,'eligible_for_scheduling':False}


def read_json(path):
    def pairs(items):
        out={}
        for k,v in items:
            require(k not in out,'duplicate enrollment JSON key');out[k]=v
        return out
    with Path(path).open('rb') as f:data=f.read(MAX_REPORT+1)
    require(len(data)<=MAX_REPORT,'enrollment JSON exceeds limit')
    try:return json.loads(data,object_pairs_hook=pairs,parse_constant=lambda _:(_ for _ in ()).throw(EnrollmentError('nonfinite JSON')))
    except (ValueError,TypeError,UnicodeError,RecursionError):raise EnrollmentError('invalid enrollment JSON') from None


def main():
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='action',required=True)
    q=sub.add_parser('discover-host');q.add_argument('--node',required=True);q.add_argument('--revision',required=True,type=int);q.add_argument('--kube-context')
    q=sub.add_parser('observe-k8s');q.add_argument('--node',required=True);q.add_argument('--context',required=True)
    q=sub.add_parser('challenge');q.add_argument('--registry',required=True);q.add_argument('--node',required=True);q.add_argument('--revision',type=int,required=True);q.add_argument('--operator',required=True)
    q=sub.add_parser('sign');q.add_argument('--report',required=True);q.add_argument('--challenge',required=True);q.add_argument('--key-env',required=True);q.add_argument('--confirm-reviewed-report',action='store_true',required=True)
    q=sub.add_parser('register');q.add_argument('--registry',required=True);q.add_argument('--envelope',required=True);q.add_argument('--operator',required=True);q.add_argument('--key-env',required=True);q.add_argument('--confirm-trusted-coordinator',action='store_true',required=True)
    q=sub.add_parser('status');q.add_argument('--registry',required=True)
    a=p.parse_args()
    try:
        if a.action=='discover-host':result=collect_host(a.node,a.revision,kube_context=a.kube_context)
        elif a.action=='observe-k8s':result={'scope':'KUBERNETES_READ_ONLY_OBSERVATION_NOT_DEVICE_PROOF','node_id':a.node,'observation':observe_kubernetes(a.context,a.node),'eligible_for_scheduling':False}
        elif a.action=='sign':result=sign_report(read_json(a.report),read_json(a.challenge),key_from_env(a.key_env))
        else:
            if a.action=='status':require(Path(a.registry).is_file(),'registry does not exist')
            with EnrollmentRegistry(a.registry) as reg:
                if a.action=='challenge':result=reg.issue(a.node,a.revision,a.operator)
                elif a.action=='register':
                    envelope=read_json(a.envelope);require(type(envelope) is dict and type(envelope.get('challenge')) is dict and envelope['challenge'].get('operator')==a.operator,'operator key binding mismatch')
                    result=reg.register(envelope,key_from_env(a.key_env))
                else:result=reg.snapshot()
        print(json.dumps(result,indent=2));return 0
    except (EnrollmentError,OSError,TypeError,OverflowError,KeyError)+SQLITE_ERRORS:
        # No paths, command output, credential values, or raw submitted report
        # in failure messages. Exit is mandatory failure, not an empty inventory.
        print(json.dumps({'status':'UNVERIFIED_OR_REJECTED','scope':'node discovery/enrollment','physical_hardware_proven':False,'eligible_for_scheduling':False}),file=sys.stderr);return 2

if __name__=='__main__':raise SystemExit(main())

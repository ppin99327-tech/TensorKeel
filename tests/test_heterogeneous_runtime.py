"""Independent heterogeneous CPU fixture engines; not CUDA/vLLM validation."""
import copy,os,subprocess,sys,tempfile,time,unittest
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import patch
from broker import BrokerError
from software_slices import MIB
from vllm_slice_executor import ModelSlices,ModelSliceError,engine_args
from test_model_slices import GPU,GEN,layout


def hetero():
    raw=layout();contract={k:raw.pop(k) for k in ('model_manifest_sha256','kv_bytes_per_token','max_context','tokenizer_subpath')}
    raw['models']={'alpha':{**contract},'beta':{**contract,'model_manifest_sha256':'b'*64,'kv_bytes_per_token':131072,'max_context':128,'tokenizer_subpath':'tokens'}}
    raw['slices'][0]['profile']='alpha';raw['slices'][1]['profile']='beta'
    return raw

class MultiModelRuntime(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);root=Path(self.temp.name)
        self.configs={}
        for a,tok in (('alpha','tok'),('beta','tokens')):
            model=root/a;model.mkdir();(model/tok).mkdir()
            self.configs[a]={'model':model,'manifest':root/(a+'.manifest'),'tokenizer':model/tok}
        self.tokenizers={'alpha':lambda x:[ord(c) for c in x],'beta':lambda x:[42]*(2*len(x))}
        self.raw=hetero();self.launches=[]
        def launcher(s,path):
            self.launches.append((s.id,s.profile))
            return subprocess.Popen([sys.executable,str(Path(__file__).with_name('model_slice_fixture.py')) ,str(path),'gf-'+s.id],start_new_session=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        self.launcher=launcher
        self.backend=self.make();self.addCleanup(self.backend.close)
    def make(self,**kw):
        args={'profile_configs':self.configs,'fixture_launcher':self.launcher,'fixture_tokenize':self.tokenizers,'start_timeout':5,'lease_timeout':15,'idle_seconds':1};args.update(kw)
        return ModelSlices(self.raw,GPU,**args)
    def job(self,profile,id,payload=None):
        return {'id':id,'payload':payload or GEN,'slice_id':profile+'-model','slice_layout_sha256':self.backend.layout_digest,'model_profile':profile}
    def test_per_profile_config_and_engine_contract(self):
        a,b=(self.backend.runtime_for(self.backend.layout.by_id(x+'-model')) for x in ('alpha','beta'))
        self.assertNotEqual(a.model,b.model);self.assertEqual(a.contract.model_manifest_sha256,'a'*64);self.assertEqual(b.contract.model_manifest_sha256,'b'*64)
        self.assertEqual(a.tokenize('abc'),[97,98,99]);self.assertEqual(b.tokenize('abc'),[42]*6)
        for p,r in (('alpha',a),('beta',b)):
            s=self.backend.layout.by_id(p+'-model');args=engine_args(r.model,r.tokenizer,r.contract,s,'private.sock')
            self.assertEqual(args[args.index('--model')+1],str(r.model));self.assertEqual(args[args.index('--tokenizer')+1],str(r.tokenizer));self.assertEqual(args[args.index('--max-model-len')+1],str(r.contract.max_context));self.assertEqual(args[args.index('--kv-cache-memory-bytes')+1],str(s.kv_mib*MIB))
        bad=copy.deepcopy(self.configs);bad.pop('beta')
        with self.assertRaises(ValueError):self.make(profile_configs=bad)
        bad=copy.deepcopy(self.configs);bad['beta']['tokenizer']=bad['alpha']['tokenizer']
        with self.assertRaisesRegex(ValueError,'tokenizer'):self.make(profile_configs=bad)
        with self.assertRaises(ValueError):self.make(fixture_tokenize=self.tokenizers['alpha'])
        with self.assertRaises(ValueError):self.make(model=self.configs['alpha']['model'])
        bad=copy.deepcopy(self.configs);bad['beta']['unexpected']='arbitrary'
        with self.assertRaises(ValueError):self.make(profile_configs=bad)
    def test_actual_per_profile_artifact_hashes_with_mock_device_and_tokenizer(self):
        from model_manifest import create
        from unittest.mock import Mock
        raw=hetero()
        for key,cfg in self.configs.items():
            (cfg['model']/'weights.safetensors').write_bytes(key.encode())
            (cfg['tokenizer']/'config.json').write_text('{}')
            raw['models'][key]['model_manifest_sha256']=create(cfg['model'],cfg['manifest'])
        fake=SimpleNamespace(AutoTokenizer=SimpleNamespace(from_pretrained=Mock(return_value=SimpleNamespace(encode=lambda s,**kw:[1]))))
        report={'uuid':GPU,'total_mib':8192,'free_mib':8192}
        with patch('vllm_slice_executor.discover',return_value=report),patch('vllm_slice_executor.idle_device'),patch('vllm_slice_executor.os.statvfs',return_value=SimpleNamespace(f_flag=os.ST_RDONLY)),patch.dict(sys.modules,{'transformers':fake}):
            backend=ModelSlices(raw,GPU,profile_configs=self.configs)
            try:
                self.assertEqual(fake.AutoTokenizer.from_pretrained.call_count,2)
                for key in self.configs:
                    spec=backend.layout.by_id(key+'-model');backend.before_start(spec)
                # Mutate beta manifest after initial verification; only that
                # profile's future launch is refused. No actual engine runs.
                self.configs['beta']['manifest'].write_text('{}')
                backend.before_start(backend.layout.by_id('alpha-model'))
                with self.assertRaises(ModelSliceError):backend.before_start(backend.layout.by_id('beta-model'))
                with self.assertRaisesRegex(ValueError,'manifest SHA256 mismatch'):ModelSlices(raw,GPU,profile_configs=self.configs)
            finally:backend.close()
    def test_profile_mismatch_and_context_rejected_before_launch(self):
        j=self.job('alpha','1');j['model_profile']='beta'
        with self.assertRaises(ValueError):self.backend.batch_with_assignments([j])
        payload={**GEN,'prompt':'x'*60,'max_tokens':16}
        with self.assertRaises(BrokerError):self.backend.batch_with_assignments([self.job('beta','2',payload)])
        self.assertEqual(self.launches,[])
        self.assertEqual(self.backend.batch_with_assignments([self.job('alpha','3',payload)])[0]['usage']['prompt_tokens'],60)
    def test_independent_fixture_process_failure_reclaim_and_recovery(self):
        a,b=self.backend.batch_with_assignments([self.job('alpha','1'),self.job('beta','2')]);self.assertEqual(a['usage']['prompt_tokens'],5);self.assertEqual(b['usage']['prompt_tokens'],10)
        ainst=self.backend.instances['alpha-model'];binst=self.backend.instances['beta-model'];old_b=binst.proc.pid
        self.assertNotEqual(ainst.proc.pid,binst.proc.pid)
        a,b=self.backend.batch_with_assignments([self.job('alpha','3',{**GEN,'prompt':'CRASH_FIXTURE'}),self.job('beta','4')])
        self.assertIsInstance(a,ModelSliceError);self.assertEqual(b['usage']['prompt_tokens'],10);self.assertEqual(ainst.state,'failed');self.assertEqual(binst.proc.pid,old_b)
        result=self.backend.batch_with_assignments([self.job('alpha','5')]);self.assertEqual(result[0]['usage']['prompt_tokens'],5);self.assertEqual(ainst.generation,2)
        ainst.last_used=binst.last_used=time.monotonic()-2
        # Reclaimer cannot stop active/locked alpha. It can reclaim idle beta independently.
        with ainst.lock:self.backend.cache_report()
        self.assertIsNotNone(ainst.proc);self.assertIsNone(binst.proc);self.assertEqual(binst.state,'cold')
        self.backend.cache_report();self.assertIsNone(ainst.proc)
        result=self.backend.batch_with_assignments([self.job('beta','6')]);self.assertEqual(result[0]['usage']['prompt_tokens'],10);self.assertEqual(binst.generation,2)
        self.assertEqual(ainst.state,'cold');self.assertEqual(self.backend.layout.by_id('beta-model').kv_mib,256)
        self.backend.close()
        with self.assertRaises(ModelSliceError):self.backend.batch_with_assignments([self.job('alpha','7')])
        self.assertTrue(all(i.proc is None for i in self.backend.instances.values()))

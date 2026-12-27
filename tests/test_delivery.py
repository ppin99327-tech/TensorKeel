import hashlib,json,tempfile,unittest,zipfile
from pathlib import Path
from unittest.mock import patch
from delivery import install,gpu_check,availability

class OfflineDelivery(unittest.TestCase):
    def archive(self,path,valid=True):
        payload=b'trusted source fixture'
        manifest={'fixture.txt':hashlib.sha256(payload if valid else b'corrupt').hexdigest()}
        with zipfile.ZipFile(path,'w') as z:
            z.writestr('fabric/fixture.txt',payload);z.writestr('fabric/source-checksums.json',json.dumps(manifest))
    def test_install_manifest_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);a=p/'source.zip';self.archive(a);target=p/'install'
            with patch('delivery.cpu_check',return_value={'cpu_reference_verified':True}) as smoke:
                r=install(a,target);self.assertEqual(r['manifest_files'],1);self.assertTrue((target/'acceptance.json').exists());self.assertTrue((target/'fabric/fixture.txt').exists())
                with self.assertRaises(ValueError):install(a,target)
                smoke.assert_called_once()
    def test_corrupt_release_and_failed_smoke_leave_no_install(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);a=p/'source.zip';self.archive(a,False);target=p/'install'
            with patch('delivery.cpu_check') as smoke:
                with self.assertRaises(ValueError):install(a,target)
                self.assertFalse(target.exists());smoke.assert_not_called()
            self.archive(a)
            with patch('delivery.cpu_check',side_effect=RuntimeError('fixture failure')):
                with self.assertRaises(RuntimeError):install(a,target)
            self.assertFalse(target.exists())
    def test_gpu_offline_reject_simulation(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'config.json';p.write_text(json.dumps({'simulation_only':True,'workers':{'w':{'backend':'cuda'}}}))
            with patch('delivery.verify_context',return_value={'profile':'cuda','files':{}}):
                with self.assertRaises(ValueError):gpu_check(Path(d),p,128)
    def test_diagnose_never_certifies_hardware(self):
        r=availability();self.assertFalse(r['engine_connection_verified']);self.assertFalse(r['gpu_runtime_verified'])

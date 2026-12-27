import unittest,hashlib,json
from pathlib import Path
from api_contract import route,validate
from broker import describe
from software_slices import parse_layout,group_jobs
from slice_executor import SliceExecutor,SliceFailure
from gpu_image_delivery import cuda_pins
from test_software_slices import layout,P

class ReleaseHardening(unittest.TestCase):
    def test_registration_digest_schema_matches_openapi(self):
        schema=route('POST','/worker/register')['body']
        msg={'session':'fixture','physical_id':'fixture','slice_layout_sha256':'a'*64}
        validate(msg,schema)
        for value in ('g'*64,'A'*64,'a'*63+'\n'):
            with self.assertRaisesRegex(ValueError,'pattern'):validate({**msg,'slice_layout_sha256':value},schema)
    def test_bad_estimator_charges_never_decrease_slice_budget(self):
        l=parse_layout(layout(),'cpu');j={'id':'1','payload':P,'slice_id':'alpha-slice','slice_layout_sha256':l.digest}
        group_jobs(l,[j],describe)
        for bad in (('valid',-1,1),('valid',1,-1),('valid',float('nan'),1),('valid',True,1),('valid',1,False),('',1,1),('valid',0,1)):
            with self.assertRaisesRegex(ValueError,'estimator charge'):group_jobs(l,[j],lambda _:bad)
        with self.assertRaisesRegex(ValueError,'job id'):group_jobs(l,[{**j,'id':''}],describe)
    def test_matrix_runtime_rejects_simultaneous_lease(self):
        ex=SliceExecutor(layout(),'cpu','demo-cpu-fixture')
        j={'id':'1','payload':P,'slice_id':'alpha-slice','slice_layout_sha256':ex.layout_digest}
        with ex._lease_lock:
            with self.assertRaisesRegex(SliceFailure,'another'):ex.batch_with_assignments([j])
        self.assertEqual(ex.batch_with_assignments([j])[0],[[19,22],[43,50]])
    def test_security_overlay_keeps_historical_a100_evidence_unchanged(self):
        root=Path(__file__).resolve().parents[1];historical=json.loads((root/'docs/evidence/a100-runtime.json').read_text())
        lock=(root/'docs/evidence/a100-torch-cu126.lock').read_bytes()
        self.assertEqual(hashlib.sha256(lock).hexdigest(),historical['torch_lock_sha256'])
        self.assertIn(('setuptools','78.1.0'),map(tuple,historical['installed']))
        pins=cuda_pins(root);self.assertEqual(len(pins),30)
        self.assertEqual(pins['setuptools'],{'version':'84.1.0','file':'setuptools-84.1.0-py3-none-any.whl','sha256':'5231689c6ac8156cd155cfb98c3fd6fb252c3e7e9bd3d78b64d3c55f132624c9'})

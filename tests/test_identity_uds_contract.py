import unittest
from unittest.mock import patch
from ci_identity_lab import VERSION,TAR_SHA256,SOURCE
from vllm_slice_executor import ModelSlices,UnixHTTP,request
from test_model_slices import layout,GPU

class IdentityUdsContract(unittest.TestCase):
    def test_fixture_transport_is_explicit_and_not_public_option(self):
        with self.assertRaisesRegex(ValueError,'explicit test launcher'):
            ModelSlices(layout(),GPU,'model','manifest','model/tok',fixture_unix=True)
    def test_production_request_cannot_fall_back_to_tcp(self):
        from unittest.mock import Mock
        with patch('vllm_slice_executor.UnixHTTP',side_effect=PermissionError('fixture')) as uds,patch('vllm_slice_executor.http.client.HTTPConnection') as tcp:
            with self.assertRaises(PermissionError):request('/tmp/unused-unix.sock','GET','/health',10**20,fixture=False)
            uds.assert_called_once();tcp.assert_not_called()
    def test_external_provider_is_pinned(self):
        self.assertEqual(VERSION,'26.8.4');self.assertRegex(TAR_SHA256,r'^[0-9a-f]{64}$');self.assertTrue(SOURCE.startswith('https://github.com/keycloak/keycloak/releases/download/'))

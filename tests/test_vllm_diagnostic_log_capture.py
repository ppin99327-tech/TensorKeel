import json,os,pathlib,sys,tempfile,unittest
from ci_vllm_normalization import capture_diagnostic_build
class LogCapture(unittest.TestCase):
    def test_failed_build_retains_both_streams_and_records(self):
        with tempfile.TemporaryDirectory() as d:
            out=pathlib.Path(d)
            script="import sys; print('#7 0.2 VLLM_DUPLICATE_HEADER {\\\"label\\\":\\\"root\\\"}'); print('#7 0.3 VLLM_DUPLICATE_GROUP {\\\"name\\\":\\\"x\\\"}',file=sys.stderr); sys.exit(1)"
            with self.assertRaisesRegex(ValueError,"raw output"):capture_diagnostic_build([sys.executable,"-c",script],os.environ,out,10)
            self.assertIn("VLLM_DUPLICATE_HEADER",(out/"build.stdout").read_text())
            self.assertIn("VLLM_DUPLICATE_GROUP",(out/"build.stderr").read_text())
            self.assertEqual(len(json.loads((out/"duplicate-inventory.json").read_text())),2)
if __name__=="__main__":unittest.main()

import unittest
from serving_image import validate_runtime,BLOCKED_VLLM_BASE
def spec():
    return {"schema":"gf-dedicated-serving-runtime-v1","engine":"vllm","base_image":"private.example/approved@sha256:"+"a"*64,
            "python":"3.14","cuda":"13.2","minimum_driver":"580.0","compute_capabilities":["8.0"],"packages":{"vllm":"0.35.0","torch":"2.14.0","transformers":"5.25.0"},
            "engine_binary":None,"engine_binary_sha256":None,"engine_revision":"reviewed","review_reference":"operator-review","mode":"generate"}
class Blocker(unittest.TestCase):
    def test_exact_bad_version_or_digest_cannot_qualify(self):
        for version in ("0.36.0","0.36.0+cu132","0!0.36.0","0.36.0.0"):
            s=spec();s["packages"]["vllm"]=version
            with self.assertRaisesRegex(ValueError,"strict dependency"):validate_runtime(s)
            s["review_reference"]="evaluation-only:diagnostic";self.assertEqual(validate_runtime(s),s)
        s=spec();s["base_image"]="private.example/copy@sha256:"+BLOCKED_VLLM_BASE
        with self.assertRaisesRegex(ValueError,"strict dependency"):validate_runtime(s)
        self.assertEqual(validate_runtime(spec())["packages"]["vllm"],"0.35.0")

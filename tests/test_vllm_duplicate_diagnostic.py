import contextlib,io,json,pathlib,subprocess,unittest
from unittest.mock import patch
from vllm_apt_guard import emit_inventory_diagnostic,compare_nonroot_diagnostic,validate_before
def row(name,version,path):
    return {"name":name,"version":version,"path":path,"owners":[],"installer":"","record":False,"metadata_sha256":{}}
class DuplicateDiagnostic(unittest.TestCase):
    def test_same_version_groups_stay_separate_and_gate_stays_closed(self):
        rows=[row("extra","1","/usr/lib/python3/dist-packages/extra-1.dist-info"),row("extra","1","/usr/lib/python3/dist-packages/extra.egg-info"),row("single","1","/example")]
        with patch("vllm_apt_guard.owners",return_value=["python3-extra"]),contextlib.redirect_stdout(io.StringIO()) as out:
            emit_inventory_diagnostic(rows,"build-root")
        lines=out.getvalue().splitlines();self.assertEqual(len(lines),3)
        head=json.loads(lines[0].split(" ",1)[1]);self.assertEqual(head["observed_groups"],["extra"]);self.assertEqual(head["total_metadata_records"],3)
        group=json.loads(lines[1].split(" ",1)[1]);self.assertTrue(group["same_version"]);self.assertEqual(len(group["records"]),2)
        self.assertEqual(group["distinct_canonical_paths"],2)
        self.assertFalse(head["production_ready"]);self.assertTrue(head["purge_has_not_started"])
        with self.assertRaisesRegex(ValueError,"unexpected duplicate Python distributions"):validate_before(rows)
    def test_duplicate_canonical_path_not_counted_as_distinct_install(self):
        r=row("duplicated","2","/tmp/path")
        with contextlib.redirect_stdout(io.StringIO()) as out:emit_inventory_diagnostic([r,r],"fixture")
        g=json.loads(out.getvalue().splitlines()[1].split(" ",1)[1]);self.assertEqual(g["distinct_canonical_paths"],1);self.assertEqual(len(g["records"]),2)
        with self.assertRaisesRegex(ValueError,"duplicate path identity"):validate_before([r,r])
    def test_child_uses_exact_nonroot_identity_and_home(self):
        result=subprocess.CompletedProcess([],0,"VLLM_DUPLICATE_HEADER {}\n","")
        with patch("vllm_apt_guard.subprocess.run",return_value=result) as call,contextlib.redirect_stdout(io.StringIO()) as out:compare_nonroot_diagnostic()
        _,kwargs=call.call_args;self.assertEqual(kwargs["user"],1000);self.assertEqual(kwargs["group"],1000);self.assertEqual(kwargs["extra_groups"],[]);self.assertEqual(kwargs["env"]["HOME"],"/tmp");self.assertEqual(kwargs["env"]["NVIDIA_VISIBLE_DEVICES"],"void")
        self.assertIn("VLLM_NONROOT_DIAGNOSTIC",out.getvalue())
    def test_group_bound_fails_closed(self):
        rows=[row("x","1",f"/tmp/x{i}") for i in range(33)]
        with contextlib.redirect_stdout(io.StringIO()),self.assertRaisesRegex(ValueError,"group bound"):emit_inventory_diagnostic(rows,"fixture")
if __name__=="__main__":unittest.main()

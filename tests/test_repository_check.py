import shutil,subprocess,tempfile,unittest
from pathlib import Path
from repository_check import check

@unittest.skipUnless(shutil.which("git"),"local Git executable absent")
class RepositoryCheck(unittest.TestCase):
    def test_inventory_staging_and_modified_source_gate(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            (root/"source-release-files.txt").write_text("README.md\nsource-release-files.txt\n")
            (root/"README.md").write_text("# reviewed\n")
            def git(*args):subprocess.run(["git","-C",str(root),*args],check=True,capture_output=True)
            git("init","-q")
            with self.assertRaisesRegex(ValueError,"Git index"):check(root)
            git("add","README.md","source-release-files.txt")
            self.assertTrue(check(root)["exact_inventory"])
            (root/"README.md").write_text("# modified\n")
            with self.assertRaisesRegex(ValueError,"working-tree"):check(root)
            git("add","README.md")
            git("update-index","--assume-unchanged","README.md")
            (root/"README.md").write_text("# hidden changed\n")
            with self.assertRaisesRegex(ValueError,"working-tree"):check(root)
            git("update-index","--no-assume-unchanged","README.md")
            git("add","README.md")
            (root/"extra.txt").write_text("unreviewed\n")
            with self.assertRaisesRegex(ValueError,"inventory mismatch"):check(root)
            (root/"extra.txt").unlink()
            git("rm","--cached","-f","README.md")
            with self.assertRaisesRegex(ValueError,"Git index"):check(root)

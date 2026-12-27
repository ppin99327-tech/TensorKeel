"""Source archive checks with isolated fictitious source trees."""
import json
from pathlib import Path
import tempfile
import unittest
import zipfile
from package_source import build, LIST, MANIFEST, get_entries
from verify_release import validate


class Packaging(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base=Path(self.tmp.name);self.root=self.base/"repo";self.root.mkdir()
        (self.root/"readme.md").write_text("sample\n")
        (self.root/LIST).write_text("readme.md\n"+LIST+"\n")

    def test_exact_reproducibility_and_integrity(self):
        a=self.base/"a.zip";b=self.base/"b.zip"
        x=build(self.root,a,"0.35");y=build(self.root,b,"0.35")
        self.assertEqual(a.read_bytes(),b.read_bytes());self.assertEqual(x["sha256"],y["sha256"])
        self.assertFalse(x["signed"]);self.assertFalse(x["published"]);self.assertEqual(validate(a)[1],2)
        with zipfile.ZipFile(a) as z:
            self.assertEqual(set(json.loads(z.read("tensorkeel-0.35/"+MANIFEST))),{"readme.md",LIST})

    def test_unknown_and_missing_entries_fail(self):
        q=self.root/"hidden.txt";q.write_text("private")
        with self.assertRaises(ValueError):build(self.root,self.base/"a.zip","0.35")
        q.unlink();(self.root/"readme.md").unlink()
        with self.assertRaises(ValueError):build(self.root,self.base/"b.zip","0.35")

    def test_symlink_outside_inventory_fails(self):
        x=self.root/"readme.md";x.unlink();x.symlink_to(self.base/"outside")
        with self.assertRaises(ValueError):build(self.root,self.base/"a.zip","0.35")

    def test_token_shape_fails_without_emitting_value(self):
        (self.root/"readme.md").write_text("gh"+"p_"+"X"*36)
        with self.assertRaisesRegex(ValueError,"potential embedded secret"):build(self.root,self.base/"a.zip","0.35")

    def test_invalid_list_and_output_refused(self):
        with self.assertRaises(ValueError):build(self.root,self.root/"a.zip","0.35")
        q=self.base/"a.zip";q.write_text("existing")
        with self.assertRaises(ValueError):build(self.root,q,"0.35")
        self.assertEqual(q.read_text(),"existing")
        (self.root/LIST).write_text("../escape\n"+LIST+"\n")
        with self.assertRaises(ValueError):get_entries(self.root)

class VerifyArchive(unittest.TestCase):
    def test_rejects_unsafe_entries(self):
        for entry in ("gpu-fabric-0.35/../escape","gpu-fabric-0.35/C:/drive","gpu-fabric-0.35/./dot","gpu-fabric-0.35/a//b","gpu-fabric-0.35/dir/"):
            with self.subTest(entry=entry),tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp)/"bad.zip"
                with zipfile.ZipFile(p,"w") as z:z.writestr(entry,b"test")
                with self.assertRaises(ValueError):validate(p)

    def test_rejects_case_collision_and_file_directory_conflict(self):
        for names in (("root/a","root/A"),("root/a","root/a/b"),("root/A","root/a/b")):
            with self.subTest(names=names),tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp)/"bad.zip"
                with zipfile.ZipFile(p,"w") as z:
                    for n in names:z.writestr(n,b"test")
                with self.assertRaises(ValueError):validate(p)

    def test_rejects_duplicate_manifest_keys(self):
        import hashlib
        d=hashlib.sha256(b"x").hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"bad.zip"
            with zipfile.ZipFile(p,"w") as z:
                z.writestr("root/a",b"x")
                z.writestr("root/"+MANIFEST,'{"a":"'+d+'","a":"'+d+'"}')
            with self.assertRaisesRegex(ValueError,"duplicate manifest key"):validate(p)

"""Filesystem and real CLI distribution tests. Tiny synthetic weights only."""
import concurrent.futures
import datetime
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from model_distribution import ArtifactRepository, transfer, copy_file
from model_install import ModelStore

ROOT=Path(__file__).resolve().parents[1]
LICENSE=b"Synthetic operator review fixture license only; no real model."
def fixture(stage, revision, data=b"\0\0\0\0"):
    model=stage/"model";model.mkdir(parents=True)
    (model/"config.json").write_text(json.dumps({"model_type":"llama","architectures":["LlamaForCausalLM"],"max_position_embeddings":4096}))
    (model/"tokenizer.json").write_text(json.dumps({"model":{"type":"BPE","vocab":{"synthetic":0},"merges":[]}}))
    (model/"tokenizer_config.json").write_text("{}")
    (model/"LICENSE").write_bytes(LICENSE)
    header=json.dumps({"weight":{"dtype":"F32","shape":[1],"data_offsets":[0,4]}}).encode()
    (model/"model.safetensors").write_bytes(struct.pack("<Q",len(header))+header+data)
    review={"schema":"gpu-fabric-model-review-v1","source":{"uri":"https://huggingface.co/fixture/model","revision":revision*40},
            "license":{"spdx":"Apache-2.0","file":"LICENSE","sha256":hashlib.sha256(LICENSE).hexdigest(),"reviewed_by":"fixture-reviewer","reviewed_at":datetime.date.today().isoformat(),"reference":"fixture-only"},
            "runtime":{"profile":"fixture","kv_bytes_per_token":1024,"max_context":4096,"tokenizer_subpath":"."}}
    (stage/"review.json").write_text(json.dumps(review))


class Distribution(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name)
        self.staging=self.root/"staging";self.installed=self.root/"installed"
        self.repo=self.root/"repo";self.cache=self.root/"cache"
        for r in (self.staging,self.installed,self.repo,self.cache):r.mkdir()
        self.store=ModelStore(self.staging,self.installed)
        self.a=self.install("a","a")
    def tearDown(self):
        for base,dirs,files in os.walk(self.root):
            os.chmod(base,0o700)
        self.temp.cleanup()
    def install(self,stage,rev,data=b"\0\0\0\0"):
        fixture(self.staging/stage,rev,data)
        spec={"stage_id":stage};plan=self.store.plan(spec)
        return self.store.install(spec,plan["plan_sha256"])["artifact_id"]
    def cli(self,*args,success=True):
        p=subprocess.run([sys.executable,str(ROOT/"model_distribution.py"),"--source-root",str(self.installed),"--repository-root",str(self.repo),"--cache-root",str(self.cache),*args],capture_output=True,text=True,timeout=10)
        self.assertEqual(p.returncode,0 if success else 2,p.stdout+p.stderr)
        return json.loads(p.stdout)
    def test_cli_publish_fetch_rebased_verified_readonly(self):
        publish=self.cli("publish","--artifact-id",self.a);self.assertTrue(publish["complete"])
        self.assertGreater(publish["source_bytes"],0)
        self.assertEqual(self.cli("catalog")[0]["artifact_id"],self.a)
        self.assertFalse(self.cli("catalog")[0]["verified"])
        fetch=self.cli("fetch","--artifact-id",self.a);self.assertTrue(fetch["complete"])
        record=self.cli("verify","--location","cache","--artifact-id",self.a)
        self.assertTrue(record["verified"])
        self.assertEqual(Path(record["inference_profile"]["model"]),self.cache/self.a/"model")
        self.assertEqual(record["manifest_sha256"],publish["manifest_sha256"])
        self.assertFalse((self.cache/self.a/"model/model.safetensors").stat().st_mode&0o222)
        self.assertFalse(record["hardware_validated"]);self.assertFalse(record["commercial_authorization"])
        repeat=self.cli("fetch","--artifact-id",self.a)
        self.assertTrue(repeat["already_cached"]);self.assertEqual(repeat["source_bytes"],0)
    def test_cli_pause_resume_and_uncommitted_temporary_shard(self):
        part=self.cli("publish","--artifact-id",self.a,"--max-files","2")
        self.assertFalse(part["complete"]);self.assertEqual(part["verified_files"],2)
        self.assertFalse((self.repo/self.a).exists());self.assertEqual(self.cli("catalog"),[])
        partial=self.repo/(".transfer-"+self.a)
        (partial/".copying").write_bytes(b"partial shard from stopped process")
        final=self.cli("publish","--artifact-id",self.a)
        self.assertTrue(final["complete"]);self.assertEqual(final["resumed_files"],2)
        self.assertEqual(part["source_bytes"]+final["source_bytes"],final["total_bytes"])
        self.assertFalse(partial.exists())
    def test_exception_mid_transfer_retains_verified_completed_files(self):
        calls=[]
        def interrupted(*args,**kwargs):
            if calls:raise OSError("simulated IO interruption")
            calls.append(1);return copy_file(*args,**kwargs)
        with patch("model_distribution.copy_file",side_effect=interrupted):
            with self.assertRaisesRegex(OSError,"interruption"):
                transfer(self.installed,self.repo,self.a)
        self.assertFalse((self.repo/self.a).exists())
        final=transfer(self.installed,self.repo,self.a)
        self.assertTrue(final["complete"]);self.assertEqual(final["resumed_files"],1)
    def test_actual_process_exit_mid_transfer_and_resume(self):
        # The child really exits without finally handlers immediately after a
        # completed file; kernel closes its lock. Leave incomplete pending
        # bytes as if stopped while writing the next file.
        code="""import os,sys
from pathlib import Path
import model_distribution as d
orig=d.copy_file
def stop(*args,**kwargs):
    orig(*args,**kwargs)
    (args[3]/d.COPYING).write_bytes(b'incomplete shard')
    os._exit(77)
d.copy_file=stop
d.transfer(sys.argv[1],sys.argv[2],sys.argv[3])
"""
        p=subprocess.run([sys.executable,"-c",code,str(self.installed),str(self.repo),self.a],cwd=ROOT,capture_output=True,text=True,timeout=10)
        self.assertEqual(p.returncode,77,p.stderr)
        self.assertFalse((self.repo/self.a).exists())
        resumed=self.cli("publish","--artifact-id",self.a)
        self.assertTrue(resumed["complete"]);self.assertEqual(resumed["resumed_files"],1)
    def test_incremental_reuse_across_reviewed_versions(self):
        transfer(self.installed,self.repo,self.a);transfer(self.repo,self.cache,self.a)
        b=self.install("b","b",data=b"\x01\x02\x03\x04")
        publish=transfer(self.installed,self.repo,b)
        self.assertGreater(publish["local_reused_bytes"],0);self.assertGreater(publish["source_bytes"],0)
        fetched=transfer(self.repo,self.cache,b)
        self.assertGreater(fetched["local_reused_bytes"],0);self.assertGreater(fetched["source_bytes"],0)
        self.assertEqual(fetched["source_bytes"]+fetched["local_reused_bytes"],fetched["total_bytes"])
        a_file=self.cache/self.a/"model/LICENSE";b_file=self.cache/b/"model/LICENSE"
        self.assertNotEqual(a_file.stat().st_ino,b_file.stat().st_ino)
        self.assertEqual(a_file.stat().st_nlink,1);self.assertEqual(b_file.stat().st_nlink,1)
        self.assertEqual(ArtifactRepository(self.cache).verify(b)["artifact_id"],b)
    def test_capacity_limits_and_separate_roots(self):
        record=ArtifactRepository(self.installed).verify(self.a)
        with self.assertRaisesRegex(ValueError,"capacity"):transfer(self.installed,self.repo,self.a,max_bytes=record["bytes"]-1)
        with self.assertRaisesRegex(ValueError,"free space"):transfer(self.installed,self.repo,self.a,reserve_bytes=2**40)
        self.assertFalse((self.repo/self.a).exists())
        with self.assertRaisesRegex(ValueError,"separate"):transfer(self.installed,self.installed,self.a)
        with self.assertRaises(ValueError):transfer(self.installed,self.repo,"../../unsafe")
    def test_source_tamper_and_symlink_fail_closed(self):
        target=self.installed/self.a/"model/model.safetensors"
        original=target.read_bytes();target.chmod(0o644)
        target.write_bytes(original[:-1]+b"\xff");target.chmod(0o444)
        with self.assertRaisesRegex(ValueError,"hash"):transfer(self.installed,self.repo,self.a)
        self.assertFalse((self.repo/self.a).exists())
        target.chmod(0o644);target.write_bytes(original);target.chmod(0o444)
        target.parent.chmod(0o755);target.unlink();target.symlink_to(self.staging/"a/model/model.safetensors");target.parent.chmod(0o555)
        with self.assertRaisesRegex(ValueError,"nonregular"):transfer(self.installed,self.repo,self.a)
    def test_partial_tamper_and_symlink_fail_closed(self):
        transfer(self.installed,self.repo,self.a,max_files=1)
        partial=self.repo/(".transfer-"+self.a)/"model"
        existing=next(partial.iterdir());existing.chmod(0o644)
        data=existing.read_bytes();existing.write_bytes(data[:-1]+b"X");existing.chmod(0o444)
        with self.assertRaisesRegex(ValueError,"hash"):transfer(self.installed,self.repo,self.a)
        existing.unlink();existing.symlink_to(self.installed/self.a/"model/LICENSE")
        with self.assertRaises(ValueError):transfer(self.installed,self.repo,self.a)
        self.assertFalse((self.repo/self.a).exists())
    def test_concurrent_publishers_single_publication(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            results=list(ex.map(lambda _:self.cli("publish","--artifact-id",self.a),range(2)))
        self.assertEqual(sorted(r["already_cached"] for r in results),[False,True])
        self.assertEqual(len(self.cli("catalog")),1)
        self.assertTrue(self.cli("verify","--artifact-id",self.a)["verified"])
    def test_cached_tamper_cannot_be_reused(self):
        transfer(self.installed,self.repo,self.a);transfer(self.repo,self.cache,self.a)
        b=self.install("b","b")
        transfer(self.installed,self.repo,b)
        t=self.cache/self.a/"model/LICENSE";raw=t.read_bytes();t.chmod(0o644);t.write_bytes(raw[:-1]+b"X");t.chmod(0o444)
        with self.assertRaisesRegex(ValueError,"hash"):transfer(self.repo,self.cache,b)
        self.assertFalse((self.cache/b).exists())

if __name__=="__main__":unittest.main()

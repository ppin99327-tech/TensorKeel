"""Release repository documents and portable CI references must not rot."""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

class DocumentationReleaseTests(unittest.TestCase):
    def test_relative_markdown_links_exist(self):
        docs = list(ROOT.glob("*.md")) + list((ROOT / "docs").rglob("*.md")) + list((ROOT / ".github").rglob("*.md"))
        for doc in docs:
            for target in re.findall(r"\]\(([^\s)]+)\)", doc.read_text(encoding="utf-8")):
                if ":" in target or target.startswith("#"):
                    continue
                relative = target.split("#", 1)[0]
                if not relative:
                    continue
                path = (doc.parent / relative).resolve()
                with self.subTest(doc=doc.relative_to(ROOT), target=target):
                    self.assertTrue(path.is_relative_to(ROOT), "document links outside source archive")
                    self.assertTrue(path.exists(), "broken relative document link")

    def test_release_packaging_and_metadata_use_one_version(self):
        citation = (ROOT / "CITATION.cff").read_text()
        versions = re.findall(r'^version:\s*"([0-9]+\.[0-9]+\.[0-9]+(?:-(?:rc|alpha|beta)[0-9]+)?)"$', citation, re.MULTILINE)
        self.assertEqual(len(versions), 1, "canonical candidate version must appear once")
        version = versions[0]
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        invocations = re.findall(r"package_source\.py --version ([^\s]+)", workflow)
        self.assertEqual(len(invocations), 3, "offline repro twice and CPU delivery package once")
        self.assertEqual(set(invocations), {version}, "hosted archive version drift")
        source_docs = (ROOT / "docs/source-release.md").read_text()
        docs_versions = re.findall(r"package_source\.py --version ([^\s]+)", source_docs)
        self.assertEqual(docs_versions, [version, version], "documented archive version drift")
        self.assertIn(f"**{version} · Source-only Technical Preview", (ROOT / "README.md").read_text())
        self.assertTrue((ROOT / "CHANGELOG.md").read_text().startswith(f"# {version} "))
        chart = (ROOT / "charts/gpu-fabric/Chart.yaml").read_text()
        self.assertRegex(chart, rf'(?m)^version: {re.escape(version)}$')
        self.assertRegex(chart, rf'(?m)^appVersion: "{re.escape(version)}"$')
        self.assertEqual(json.loads((ROOT / "commercial-review.TEMPLATE.json").read_text())["product"], f"TensorKeel-{version}")
        self.assertIn(f'PRODUCT="TensorKeel-{version}"', (ROOT / "compliance.py").read_text())
        self.assertEqual(json.loads((ROOT / "docs/source-rights-review.example.json").read_text())["version"], version)
        rights_doc = (ROOT / "docs/source-rights-review.md").read_text()
        self.assertIn(f"--version {version} ", rights_doc)
        self.assertIn(f"tensorkeel-{version}.zip", rights_doc)

    def test_workflow_uses_revision_pinned_actions_and_minimal_permissions(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        uses = re.findall(r"^\s*-\s+uses:\s*(\S+)", workflow, re.MULTILINE)
        self.assertTrue(uses)
        for action in uses:
            with self.subTest(action=action):
                self.assertRegex(action, r"^[\w.-]+/[\w.-]+@[0-9a-f]{40}$")
        self.assertIn("permissions:\n  contents: read", workflow)
        self.assertIn("cpu-release-rehearsal:", workflow)
        self.assertIn("enterprise_acceptance.py", workflow)
        self.assertIn("benchmark_sustained.py --rounds 4", workflow)

if __name__ == "__main__":
    unittest.main()

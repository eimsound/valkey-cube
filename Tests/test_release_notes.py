"""Check the published notes and the credential examples in both guides offline."""

from pathlib import Path
import re
import subprocess
import unittest

import yaml


class ReleaseNotesTests(unittest.TestCase):
    def test_workflow_extracts_current_release_only(self):
        version = yaml.safe_load(Path("dist/chart/Chart.yaml").read_text())["version"]
        changelog = Path("CHANGELOG.md").read_text()
        headings = list(re.finditer(rf"^## {re.escape(version)} - (.+)$", changelog, re.M))
        self.assertEqual(len(headings), 1, f"Expected one dated section for {version}")
        heading = headings[0]
        self.assertRegex(heading[1], r"^\d{4}-\d{2}-\d{2}$")
        body = changelog[heading.end():].partition("\n## ")[0].strip()
        self.assertTrue(body)

        # Run only the workflow's awk program, without invoking any release steps.
        workflow = Path(".github/workflows/release.yml").read_text()
        program, = re.findall(r"""awk -v version="\$VERSION" '(.*?)' CHANGELOG\.md""", workflow, re.S)
        notes = subprocess.check_output(
            ["awk", "-v", f"version={version}", program, "CHANGELOG.md"], text=True)
        self.assertEqual(notes.strip(), body)

    def test_s3_secret_examples_use_the_tool_contract(self):
        contract = Path("src/ValkeyCube.Protocol/ValkeyToolContract.cs").read_text()
        keys = set(re.findall(r'public const string S3\w+SecretKey = "(\w+)";', contract))
        self.assertTrue(keys)
        for root in (Path("docs/src"), Path("docs/src/zh")):
            for guide in (root / "backup-and-restore.md", root / "reference.md"):
                with self.subTest(guide=guide):
                    doc = guide.read_text()
                    self.assertLessEqual(keys, set(re.findall(r"`(\w+)`", doc)))
            with self.subTest(root=root):
                backup = (root / "backup-and-restore.md").read_text()
                examples = re.findall(r"--from-file=([\w.-]+)", backup)
                self.assertEqual(set(examples), keys)


if __name__ == "__main__":
    unittest.main()

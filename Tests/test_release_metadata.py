"""Check release pins and installation guidance against the local chart."""

from pathlib import Path
import re
import unittest

import yaml


class ReleaseMetadataTests(unittest.TestCase):
    chart = yaml.safe_load(Path("dist/chart/Chart.yaml").read_text())
    version = chart["version"]
    manager = yaml.safe_load(Path("dist/chart/values.yaml").read_text())["manager"]
    install_guides = ("docs/src/getting-started.md", "docs/src/zh/getting-started.md")
    guides = ("README.md", *install_guides)

    def test_image_and_runtime_versions(self):
        self.assertEqual(self.chart["appVersion"], self.version)
        image = self.manager["image"]
        self.assertEqual(image["tag"], self.version)
        tool, = (item["value"] for item in self.manager["env"] if item["name"] == "VALKEY_TOOL_IMAGE")
        self.assertEqual(tool, f"ghcr.io/eimsound/valkey-tool:{self.version}")
        makefile = Path("Makefile").read_text().splitlines()
        self.assertIn(f'IMG ?= {image["repository"]}:{self.version}', makefile)
        self.assertIn(f"TOOL_IMG ?= {tool}", makefile)
        for source in ("Metrics/ValkeyOperatorMetrics.cs", "Workloads/Jobs/BackupJobBuilder.cs"):
            with self.subTest(source=source):
                self.assertIn(f'{self.version}"', Path(source).read_text())

    def test_release_pins(self):
        for path in (*self.guides, "docs/src/reference.md", "docs/src/zh/reference.md"):
            with self.subTest(path=path):
                doc = Path(path).read_text()
                pins = re.findall(
                    r"(?:valkey-(?:cube|tool):|manager\.image\.tag=|releases/tag/v)"
                    r"([\w.-]+)", doc)
                self.assertEqual(set(pins), {self.version})
                if path in self.guides:
                    self.assertIn(f"--version {self.version} ", doc)
                    self.assertIn(f"/download/v{self.version}/install.yaml", doc)
                    self.assertIn(f"valkey-cube-{self.version}.tgz", doc)

    def test_install_guides_describe_chart_memory_defaults(self):
        resources = self.manager["resources"]
        request = resources["requests"]["memory"]
        limit = resources["limits"]["memory"]
        release = re.escape(self.version.split("-")[-1])
        for path in self.install_guides:
            with self.subTest(path=path):
                doc = Path(path).read_text()
                self.assertRegex(doc, rf"{release}.*`{request}`.*`{limit}`")
                self.assertRegex(doc, r"preview\.4.*`128Mi`")
                self.assertNotIn(f"--set manager.resources.limits.memory={limit}", doc)


if __name__ == "__main__":
    unittest.main()

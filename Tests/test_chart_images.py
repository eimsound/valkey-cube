"""Check the two image pins in a locally rendered manager Deployment."""

from pathlib import Path
import subprocess
import unittest

import yaml


def render_images(*options):
    manifest = subprocess.check_output([
        "helm", "template", "valkey-cube", "dist/chart",
        "--show-only", "templates/manager/valkey-cube-controller-manager.yaml",
        *options,
    ], text=True)
    containers = yaml.safe_load(manifest)["spec"]["template"]["spec"]["containers"]
    manager, = (item for item in containers if item["name"] == "manager")
    tool, = (item["value"] for item in manager["env"] if item["name"] == "VALKEY_TOOL_IMAGE")
    return manager["image"], tool


class ChartImageTests(unittest.TestCase):
    version = yaml.safe_load(Path("dist/chart/Chart.yaml").read_text())["version"]
    manager = f"ghcr.io/eimsound/valkey-cube:{version}"
    tool = f"ghcr.io/eimsound/valkey-tool:{version}"

    def test_default_images(self):
        self.assertEqual(render_images(), (self.manager, self.tool))

    def test_manager_and_tool_can_roll_out_separately(self):
        manager = render_images("--set-string", "manager.image.tag=custom")
        self.assertEqual(manager, ("ghcr.io/eimsound/valkey-cube:custom", self.tool))
        tool = "registry.example.com/team/valkey-tool:custom"
        images = render_images("--set-string", f"manager.env[0].name=VALKEY_TOOL_IMAGE,manager.env[0].value={tool}")
        self.assertEqual(images, (self.manager, tool))


if __name__ == "__main__":
    unittest.main()

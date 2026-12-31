"""Check the install paths offline with Helm, kubectl kustomize and PyYAML."""

import subprocess
import unittest

import yaml


def manager_resources(*command):
    manifests = subprocess.check_output(command, text=True)
    manager, = (
        container
        for resource in yaml.safe_load_all(manifests)
        if resource and resource["kind"] == "Deployment"
        for container in resource["spec"]["template"]["spec"]["containers"]
        if container["name"] == "manager"
    )
    return manager["resources"]


class ManagerResourcesTests(unittest.TestCase):
    chart = ("helm", "template", "valkey-cube", "dist/chart")

    def test_install_defaults(self):
        for command in (self.chart, ("kubectl", "kustomize", "config/default")):
            with self.subTest(command=command):
                resources = manager_resources(*command)
                self.assertEqual(resources["limits"]["memory"], "256Mi")
                self.assertEqual(resources["requests"]["memory"], "64Mi")
                self.assertEqual(resources["limits"]["cpu"], "500m")
                self.assertEqual(resources["requests"]["cpu"], "10m")

    def test_helm_memory_override(self):
        resources = manager_resources(*self.chart, "--set", "manager.resources.limits.memory=384Mi")
        self.assertEqual(resources["limits"]["memory"], "384Mi")
        self.assertEqual(resources["requests"]["memory"], "64Mi")


if __name__ == "__main__":
    unittest.main()

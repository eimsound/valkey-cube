"""Compare both restore command references with the shared tool contract."""

from pathlib import Path
import re
import unittest


class RestoreReferenceTests(unittest.TestCase):
    def test_restore_contract_and_exit_codes(self):
        source = Path("src/ValkeyCube.Protocol/ValkeyToolContract.cs").read_text()
        version, = re.findall(r"public const int ContractVersion = (\d+);", source)
        enum = source.split("public enum ValkeyToolExitCode", 1)[1].split("}", 1)[0]
        codes = dict(re.findall(r"(\w+) = (\d+)", enum))
        reasons = ("Storage", "RestoreConflict", "Timeout", "RestoreObjectNotFound")
        for path in (Path("docs/src/reference.md"), Path("docs/src/zh/reference.md")):
            with self.subTest(path=path):
                section = path.read_text().split("### restore\n", 1)[1].split("\n### ", 1)[0]
                self.assertIn(f"valkey-tool restore --contract-version {version} ", section)
                for reason in reasons:
                    self.assertIn(f"| {codes[reason]} | `{reason}` |", section)


if __name__ == "__main__":
    unittest.main()

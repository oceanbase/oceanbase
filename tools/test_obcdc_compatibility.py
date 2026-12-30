import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml


class ObcdcCompatibilityTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        script = "gen_obcdc_compatiable_info.py"
        self.generator = root / script
        shutil.copyfile(Path(__file__).parent / "upgrade" / script, self.generator)
        self.deps = root / "oceanbase_upgrade_dep.yml"
        self.output = root / "obcdc_compatiable_ob_info.yaml"

    def generate(self, versions):
        self.deps.write_text(yaml.safe_dump(versions), encoding="utf-8")
        subprocess.run([sys.executable, str(self.generator)], check=True,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return yaml.safe_load(self.output.read_text(encoding="utf-8"))

    def test_current_version_can_appear_first(self):
        versions = [
            {"version": "4.6.0.1"},
            {"version": "4.5.0.0", "can_be_upgraded_to": ["4.5.1.0", "4.6.0.1"]},
            {"version": "4.5.1.0", "can_be_upgraded_to": ["4.6.0.1"]},
        ]
        expected = [{"obcdc_version": "4.6.0.1",
                     "compatiable_ob_version": ["4.5.0.0", "4.5.1.0", "4.6.0.1"]}]
        self.assertEqual(self.generate(versions), expected)
        self.assertEqual(self.generate(versions[::-1]), expected)

    def test_current_version_alone(self):
        self.assertEqual(self.generate([{"version": "4.6.0.1"}]), [
            {"obcdc_version": "4.6.0.1", "compatiable_ob_version": ["4.6.0.1"]},
        ])

    def test_ambiguous_target_keeps_previous_output(self):
        self.output.write_text("previous\n", encoding="utf-8")
        with self.assertRaises(subprocess.CalledProcessError):
            self.generate([
                {"version": "4.5.0.0", "can_be_upgraded_to": ["4.5.1.0"]},
                {"version": "4.5.1.0"},
                {"version": "4.6.0.1"},
            ])
        self.assertEqual(self.output.read_text(encoding="utf-8"), "previous\n")

    def test_missing_target_keeps_previous_output(self):
        self.output.write_text("previous\n", encoding="utf-8")
        with self.assertRaises(subprocess.CalledProcessError):
            self.generate([{"version": "4.5.0.0", "can_be_upgraded_to": ["4.5.1.0"]}])
        self.assertEqual(self.output.read_text(encoding="utf-8"), "previous\n")

    def test_only_reachable_versions_are_listed_once_even_with_cycles(self):
        versions = [
            {"version": "4.3.5.1", "can_be_upgraded_to": ["4.3.5.2"]},
            {"version": "4.3.5.2", "can_be_upgraded_to": ["4.3.5.1", "5.0.2.0"]},
            {"version": "4.4.0.0", "can_be_upgraded_to": ["4.4.0.1"]},
            {"version": "5.0.2.0"},
        ]
        self.assertEqual(self.generate(versions), [
            {"obcdc_version": "5.0.2.0",
             "compatiable_ob_version": ["4.3.5.1", "4.3.5.2", "5.0.2.0"]},
        ])

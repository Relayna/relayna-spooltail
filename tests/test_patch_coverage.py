import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from tools.patch_coverage import changes, check, main


class PatchCoverage(unittest.TestCase):
    def test_added_modified_and_deleted_ranges(self):
        diff = """+++ b/src/a.rs
@@ -2,0 +3,2 @@
@@ -10 +12 @@
+++ b/src/b.rs
@@ -3,2 +3,0 @@
+++ /dev/null
@@ -1,3 +0,0 @@
"""
        self.assertEqual(changes(diff), {"src/a.rs": {3, 4, 12}})

    def test_strict_threshold_and_missing_reports(self):
        patch = {"file": set(range(1, 23))}
        with redirect_stdout(StringIO()):
            self.assertTrue(check("test", {}, {}))
            self.assertFalse(check("test", patch, {}))
            lines = {n: n != 1 for n in range(1, 21)}
            self.assertFalse(check("test", patch, {"file": lines}))
            lines[21] = True
            self.assertTrue(check("test", patch, {"file": lines}))

    def test_installed_python_and_absolute_rust_paths(self):
        diff = """+++ b/src/grpc.rs
@@ -0,0 +9 @@
+++ b/cli/src/client.rs
@@ -0,0 +3 @@
+++ b/python/src/relayna_spooltail/client.py
@@ -0,0 +1 @@
+++ b/python/src/relayna_spooltail/_wire/spooltail_pb2.py
@@ -0,0 +2 @@
+++ b/src/grpc/tests.rs
@@ -0,0 +15 @@
"""
        with TemporaryDirectory() as directory, redirect_stdout(StringIO()):
            reports = Path(directory)
            (reports / "cli.lcov").write_text(
                f"SF:{Path.cwd()}/cli/src/client.rs\nDA:3,1\nend_of_record\n"
            )
            (reports / "rust.lcov").write_text(
                f"SF:{Path.cwd()}/src/grpc.rs\nDA:9,1\nend_of_record\n"
            )
            with (
                patch("sys.argv", ["patch_coverage", "BASE", "--reports", directory]),
                patch("subprocess.check_output", return_value=diff),
            ):
                for hits in (0, 1):
                    (reports / "python.xml").write_text(
                        '<coverage><class filename="site-packages/relayna_spooltail/client.py">'
                        f'<lines><line number="1" hits="{hits}"/></lines></class></coverage>'
                    )
                    if hits:
                        main()
                    else:
                        with self.assertRaises(SystemExit):
                            main()

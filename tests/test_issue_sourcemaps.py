import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import json
import re
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from issue_sourcemaps import symbolicate, upload_query


class SourceMapsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = patch.dict(os.environ, {"HOGFLARE_SOURCEMAPS_DIR": self.tmp.name})
        env.start()
        self.addCleanup(env.stop)
        self.map = {
            "version": 3, "sourceRoot": "webpack://app/", "sources": ["src/checkout.ts"],
            "names": ["charge"], "sourcesContent": ["let count = 0\nexport function charge() {\n  throw Error()\n}\n"],
            # col 0 -> source line 1, col 2, name charge; col 10 -> unmapped.
            # Generated line 1 restarts at col 0; source line/column are cumulative.
            "mappings": "AACEA,U;AACF",
        }
        self.query = {"api_key": "project-a", "release": "1.0", "filename": "https://cdn.example/app.js", "source_map": self.map}
        self.frame = {"filename": self.query["filename"], "lineno": 1, "colno": 6, "function": "n"}

    def test_symbolicates_with_context_and_preserves_raw_position(self):
        self.assertTrue(upload_query(self.query)["uploaded"])
        self.assertFalse(upload_query(self.query)["uploaded"])
        frame, = symbolicate([self.frame], "1.0", "project-a")
        self.assertEqual(frame["function"], "n")
        self.assertEqual(frame["original"], {
            "function": "charge", "filename": "webpack://app/src/checkout.ts", "lineno": 2, "colno": 3,
            "context_line": "export function charge() {", "pre_context": ["let count = 0"],
            "post_context": ["  throw Error()", "}"],
        })
        unmapped = {**self.frame, "colno": 11}
        self.assertEqual(symbolicate([unmapped], "1.0", "project-a"), [unmapped])
        other_line = symbolicate([{**self.frame, "lineno": 2}], "1.0", "project-a")
        self.assertEqual(other_line[0]["original"]["colno"], 1)
        self.assertEqual(other_line[0]["original"]["lineno"], 3)
        self.assertEqual(symbolicate([self.frame], "1.1", "project-a"), [self.frame])
        self.assertEqual(symbolicate([self.frame], "1.0", "project-b"), [self.frame])

    def test_malformed_upload_rolls_back_and_immutable_release_conflicts(self):
        invalid = {**self.query, "source_map": {**self.map, "mappings": "AACEA,!"}}
        self.assertEqual(upload_query(invalid)["status"], 400)
        self.assertEqual(symbolicate([self.frame], "1.0", "project-a"), [self.frame])
        self.assertTrue(upload_query(self.query)["uploaded"])
        self.assertEqual(upload_query(invalid)["status"], 409)
        other = {**self.query, "release": "1.1", "source_map": {**self.map, "sources": ["src/other.ts"]}}
        self.assertTrue(upload_query(other)["uploaded"])
        self.assertTrue(symbolicate([self.frame], "1.1", "project-a")[0]["original"]["filename"].endswith("other.ts"))

    def test_indexed_maps_respect_section_boundaries(self):
        index = {"version": 3, "sections": [
            {"offset": {"line": 0, "column": 1}, "map": {**self.map, "mappings": "AAAAA"}},
            {"offset": {"line": 0, "column": 5}, "map": {**self.map, "mappings": "EACEA"}},
        ]}
        self.assertTrue(upload_query({**self.query, "source_map": index})["uploaded"])
        positions = [{**self.frame, "colno": c} for c in (1, 2, 6, 8)]
        resolved = symbolicate(positions, "1.0", "project-a")
        self.assertEqual([f.get("original", {}).get("lineno") for f in resolved], [None, 1, None, 2])

    def test_resolves_real_minified_stack(self):
        app = Path(self.tmp.name, "app.ts")
        app.write_text("function checkout() {\n  throw new Error('payment refused');\n}\ncheckout();\n")
        build = Path(self.tmp.name, "dist")
        subprocess.run(["bun", "build", str(app), "--minify", "--sourcemap=external", "--outdir", str(build)],
                       check=True, capture_output=True)
        bundle = build / "app.js"
        run = subprocess.run(["node", "--no-enable-source-maps", str(bundle)], capture_output=True, text=True)
        self.assertNotEqual(run.returncode, 0)
        location = re.search(r"\bat [^\n]*?" + re.escape(str(bundle)) + r":(\d+):(\d+)", run.stderr)
        self.assertIsNotNone(location, run.stderr)
        query = {**self.query, "source_map": json.loads((build / "app.js.map").read_text())}
        self.assertTrue(upload_query(query)["uploaded"])
        line, col = map(int, location.groups())
        frame, = symbolicate([{**self.frame, "lineno": line, "colno": col}], "1.0", "project-a")
        self.assertEqual(frame["original"]["lineno"], 2)
        self.assertIn("payment refused", frame["original"]["context_line"])


if __name__ == "__main__":
    unittest.main()

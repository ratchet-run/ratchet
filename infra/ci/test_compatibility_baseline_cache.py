import hashlib
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from compatibility_baseline import MANIFEST, main, prune, read_manifest, verify


ROOT = Path(__file__).resolve().parents[2]
PINS = (
    Path("run/ratchet/ratchet-api/0.1.1/ratchet-api-0.1.1.jar"),
    Path("run/ratchet/ratchet-store-core/0.1.1/ratchet-store-core-0.1.1.jar"),
)


class CompatibilityBaselineCacheTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repository = self.root / "repository"
        self.entries = {
            path: hashlib.sha256(path.name.encode()).hexdigest()
            for path in PINS
        }

    def put(self, relative, data):
        path = self.repository / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def test_absent_or_partial_preflight_can_fall_back(self):
        self.assertFalse(verify(self.repository, self.entries, require_all=False))
        self.put(PINS[0], PINS[0].name.encode())
        self.assertFalse(verify(self.repository, self.entries, require_all=False))
        with self.assertRaisesRegex(ValueError, "Missing compatibility JARs"):
            verify(self.repository, self.entries, require_all=True)
        self.put(PINS[1], PINS[1].name.encode())
        self.assertTrue(verify(self.repository, self.entries, require_all=True))

    def test_prune_preserves_only_verified_release_jars(self):
        for path in PINS:
            self.put(path, path.name.encode())
        self.put(PINS[0].with_suffix(".pom"), b"a release POM")
        self.put(PINS[0].parent / "_remote.repositories", b"Maven tracking")
        self.put("run/ratchet/ratchet-api/0.6.2-SNAPSHOT/ratchet-api-0.6.2-SNAPSHOT.jar", b"local")
        unrelated = self.put("org/other/lib/1.0.0/lib-1.0.0.jar", b"third party")

        prune(self.repository, self.entries)

        saved = {p.relative_to(self.repository) for p in
                 (self.repository / "run/ratchet").rglob("*") if p.is_file()}
        self.assertEqual(saved, set(PINS))
        self.assertEqual(unrelated.read_bytes(), b"third party")
        self.assertEqual(list(self.root.iterdir()), [self.repository])
        for path in PINS:
            self.assertEqual((self.repository / path).read_bytes(), path.name.encode())

    def test_invalid_preflight_and_prune_fail_before_deleting_anything(self):
        original = self.put(PINS[0], b"modified")
        extra = self.put("run/ratchet/ratchet-api/local.txt", b"local")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            verify(self.repository, self.entries, require_all=False)
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            prune(self.repository, self.entries)
        self.assertEqual(original.read_bytes(), b"modified")
        self.assertEqual(extra.read_bytes(), b"local")

        original.unlink()
        target = self.root / "jar"
        target.write_bytes(PINS[0].name.encode())
        original.symlink_to(target)
        with self.assertRaisesRegex(ValueError, "Symbolic link"):
            verify(self.repository, self.entries, require_all=False)

    def test_snapshot_pom_and_traversal_pins_are_rejected(self):
        manifest = self.root / "published.sha256"
        for relative in (
            PINS[0].with_suffix(".pom"),
            "run/ratchet/ratchet-api/0.6.2-SNAPSHOT/ratchet-api-0.6.2-SNAPSHOT.jar",
            "run/ratchet/../ratchet-api/0.1.1/ratchet-api-0.1.1.jar",
        ):
            with self.subTest(relative=relative):
                manifest.write_text(f"{'0' * 64}  {relative}\n")
                with self.assertRaisesRegex(ValueError, "Invalid compatibility JAR pin"):
                    read_manifest(manifest)

    def test_preflight_preserves_ordered_dedicated_cache_paths(self):
        manifest = ROOT / MANIFEST
        output = self.root / "github-output"
        with patch("compatibility_baseline.MANIFEST", manifest), \
                patch("compatibility_baseline.Path.home", return_value=self.root), \
                patch("sys.argv", ["compatibility_baseline.py", "prepare"]), \
                patch.dict(os.environ, {"GITHUB_OUTPUT": str(output)}):
            main()
        existing_paths = [f"~/.m2/repository/{line.split()[1]}"
                          for line in manifest.read_text().splitlines()]
        self.assertEqual(output.read_text().splitlines(),
                         ["complete=false", "jars<<EOF", *existing_paths, "EOF"])

    def test_exact_hit_and_incomplete_shared_set_take_different_paths(self):
        action = (ROOT / ".github/actions/compatibility-baseline/action.yml").read_text()
        self.assertIn("if: steps.files.outputs.complete != 'true'\n      id: baseline", action)
        self.assertIn(
            "if: steps.files.outputs.complete != 'true' && steps.baseline.outputs.cache-hit != 'true'",
            action,
        )
        sequence = tuple(action.index(entry) for entry in (
            "compatibility_baseline.py prepare",
            "actions/cache/restore@",
            "compatibility_baseline.py check",
            "mvn -B -ntp -U",
            "compatibility_baseline.py verify",
            "actions/cache/save@",
        ))
        self.assertEqual(sequence, tuple(sorted(sequence)))
        self.assertIn(
            "github.event_name == 'push' && github.ref == 'refs/heads/main' && github.job == 'unit-tests'",
            action,
        )

"""Portable preservation regressions, isolated Git trees, no commits or Spark."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import verify_final_deliverables as verifier
from scripts.verify_part5_evidence import VerificationError, is_text


class FinalPreservationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.original = {
            "docs/tracked.md": b"Titre UTF-8\nunchanged text\n",
            "tests/tracked.py": b"# Also protect paths outside the old prefix list\n",
            "docs/ascii.pdf": b"%PDF-1.4\r\nASCII PDF\r\n%%EOF\r\n",
            "docs/image.png": b"\x89PNG\r\n\x1a\n\x00\xffimage",
        }
        for name, data in self.original.items():
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_bytes(data)
        self.git("init", "--quiet")
        self.git("-c", "core.autocrlf=false", "add", "--", *self.original)
        tree = self.git("write-tree").decode().strip()
        additions = {
            "notebooks/new.py": b"# phase 3 addition\nprint('unchanged')\n",
            "docs/new.pdf": b"%PDF-1.4\r\nnew binary report\r\n%%EOF\r\n",
        }
        self.original.update(additions)
        for name, data in additions.items():
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_bytes(data)
        # The original host used CRLF for text, not for the deliberately LF Git tree.
        self.snapshot = {n: hashlib.sha256(d.replace(b"\n", b"\r\n") if is_text(n, d) else d).hexdigest()
                         for n, d in self.original.items()}
        self.reference = {"commit": tree, "snapshot_digest": verifier.snapshot_digest(self.snapshot),
                          "additions": {n: {"kind": "text", "sha256_lf": hashlib.sha256(d).hexdigest()}
                                        if is_text(n, d) else {"kind": "binary"}
                                        for n, d in additions.items()}}

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True).stdout

    def verify(self):
        return verifier.verify_protected_inputs(self.root, snapshot=self.snapshot, reference=self.reference)

    def test_lf_and_crlf_checkouts_pass_for_git_and_supplemental_text(self):
        for newline in (b"\n", b"\r\n"):
            with self.subTest(newline=newline):
                for name, data in self.original.items():
                    if is_text(name, data):
                        (self.root / name).write_bytes(data.replace(b"\n", newline))
                result = self.verify()
                self.assertEqual(result["protected_file_count"], 6)
                self.assertEqual(result["git_blob_files"], 4)
                self.assertEqual(result["supplemental_files"], 2)

    def test_actual_text_changes_fail_for_both_origins_and_newlines(self):
        for name in ("docs/tracked.md", "tests/tracked.py", "notebooks/new.py"):
            for newline in (b"\n", b"\r\n"):
                with self.subTest(name=name, newline=newline):
                    path = self.root / name
                    path.write_bytes((self.original[name] + b"real modification\n").replace(b"\n", newline))
                    with self.assertRaisesRegex(VerificationError, "Modified protected text"):
                        self.verify()
                    path.write_bytes(self.original[name])

    def test_binary_line_ending_changes_fail_including_ascii_pdfs(self):
        for name in ("docs/ascii.pdf", "docs/image.png", "docs/new.pdf"):
            with self.subTest(name=name):
                path = self.root / name
                path.write_bytes(self.original[name].replace(b"\r\n", b"\n"))
                with self.assertRaisesRegex(VerificationError, "Modified protected binary"):
                    self.verify()
                path.write_bytes(self.original[name])

    def test_binary_content_changes_fail_for_both_origins(self):
        for name in ("docs/image.png", "docs/new.pdf"):
            with self.subTest(name=name):
                path = self.root / name
                path.write_bytes(self.original[name] + b"changed")
                with self.assertRaisesRegex(VerificationError, "Modified protected binary"):
                    self.verify()
                path.write_bytes(self.original[name])

    def test_reference_tree_is_used_even_when_the_index_contains_changed_text(self):
        path = self.root / "docs/tracked.md"
        path.write_bytes(b"another tree, not the reference\n")
        self.git("-c", "core.autocrlf=false", "add", "--", "docs/tracked.md")
        self.assertNotEqual(self.git("write-tree").decode().strip(), self.reference["commit"])
        with self.assertRaisesRegex(VerificationError, "Modified protected text"):
            self.verify()
        path.write_bytes(self.original["docs/tracked.md"])
        self.assertTrue(self.verify()["protected_content_unchanged"])

    def test_missing_file_and_changed_manifest_are_rejected(self):
        path = self.root / "docs/image.png"
        path.unlink()
        with self.assertRaisesRegex(VerificationError, "Missing protected file"):
            self.verify()
        path.write_bytes(self.original["docs/image.png"])
        self.snapshot.pop("docs/image.png")
        with self.assertRaisesRegex(VerificationError, "manifest changed"):
            self.verify()

    def test_supplemental_reference_cannot_silently_omit_an_input(self):
        self.reference["additions"].pop("notebooks/new.py")
        with self.assertRaisesRegex(VerificationError, "cover exactly"):
            self.verify()

    def test_only_crlf_lf_is_normalized_not_spaces_bom_or_lone_cr(self):
        for name in ("docs/tracked.md", "notebooks/new.py"):
            for data in (self.original[name] + b" ", b"\xef\xbb\xbf" + self.original[name],
                         self.original[name].replace(b"\n", b"\r")):
                with self.subTest(name=name, data=data):
                    (self.root / name).write_bytes(data)
                    with self.assertRaisesRegex(VerificationError, "Modified protected text"):
                        self.verify()
            (self.root / name).write_bytes(self.original[name])


class ProtectedCorpusRegressionTests(unittest.TestCase):
    def test_all_47_reported_false_positives_and_all_140_inputs_pass_in_lf_and_crlf(self):
        root = verifier.ROOT
        snapshot = json.loads((root / "docs/final/preserved-inputs.json").read_text(encoding="utf-8"))
        reference = json.loads((root / "docs/final/preservation-reference.json").read_text(encoding="utf-8"))
        self.assertEqual(reference["commit"], "ce22c36b113d08e4aa8c6cb62a8a3cebe5ce445f")
        for newline in (b"\n", b"\r\n"):
            with self.subTest(newline=newline), tempfile.TemporaryDirectory() as directory:
                checkout = Path(directory)
                for name in snapshot:
                    data = (root / name).read_bytes()
                    if is_text(name, data):
                        data = data.replace(b"\r\n", b"\n").replace(b"\n", newline)
                    path = checkout / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
                # Share only the original Git object database; checkout files are isolated.
                actual_command = verifier.command
                def git_reference_only(_, *args):
                    self.assertEqual(args[0], "git")
                    return actual_command(root, *args)
                with patch.object(verifier, "command", side_effect=git_reference_only):
                    result = verifier.verify_protected_inputs(checkout, snapshot=snapshot, reference=reference)
                self.assertEqual(result["protected_file_count"], 140)
                self.assertEqual(result["legacy_false_positives_eliminated"], 47)
                self.assertTrue(result["protected_content_unchanged"])


if __name__ == "__main__":
    unittest.main()

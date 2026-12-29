"""Focused verifier regressions using temporary Git trees (no commits or Spark)."""
import hashlib
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import verify_part5_evidence as verifier


class EvidenceVerificationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.text_name = "docs/protected.md"
        self.binary_name = "data/protected.png"
        self.text = b"Protected Jalon 1\nunchanged content\n"
        # Includes CRLF bytes deliberately: binary comparisons must not normalize.
        self.binary = b"\x89PNG\r\n\x1a\n\x00\xffprotected"
        for name, data in [(self.text_name, self.text), (self.binary_name, self.binary)]:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        self.git("init", "--quiet")
        self.git("-c", "core.autocrlf=false", "add", "--", self.text_name, self.binary_name)
        tree = self.git("write-tree").decode().strip()
        self.baseline = {"commit": tree, "sha256": {
            self.text_name: hashlib.sha256(self.text.replace(b"\n", b"\r\n")).hexdigest(),
            self.binary_name: hashlib.sha256(self.binary).hexdigest()},
            "initial_volumes": ["unrelated-original-host-database"]}
        (self.root / "docs/jalon2-baseline.json").write_text(json.dumps(self.baseline), encoding="utf-8")
        out = self.root / "notebooks/results/part5"
        out.mkdir(parents=True)
        for name in ["validation.json", "runtime.txt", "live-progress.json", "watermark-stages.json"]:
            shutil.copyfile(verifier.ROOT / "notebooks/results/part5" / name, out / name)
        self.config = {"name": "isolated-review-project", "services": {
            "kafka": {"volumes": [{"type": "volume", "source": "kafka-data"}]},
            "minio": {"volumes": [{"type": "volume", "source": "minio-data"}]},
            "jupyter": {"volumes": [{"type": "bind", "source": "./notebooks"}]}},
            "volumes": {"kafka-data": {"name": "custom-broker-storage"},
                        "minio-data": {"name": "custom-lake-storage"}}}
        self.volumes = [{"Name": definition["name"], "Labels": {
            "com.docker.compose.project": self.config["name"],
            "com.docker.compose.volume": logical}}
            for logical, definition in self.config["volumes"].items()]

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.root,
                              capture_output=True, check=True).stdout

    def docker(self, root, *args):
        if args[:4] == ("docker", "compose", "config", "--format"):
            return json.dumps(self.config).encode()
        if args[:3] == ("docker", "volume", "ls"):
            if "--filter" in args:
                self.assertIn("label=com.docker.compose.project=isolated-review-project", args)
            return (("\n".join(v["Name"] for v in self.volumes) + "\n")
                    if self.volumes else "").encode()
        if args[:3] == ("docker", "volume", "inspect"):
            self.assertEqual(set(args[3:]), {v["Name"] for v in self.volumes})
            return json.dumps(self.volumes).encode()
        self.fail(f"Unexpected command: {args}")

    def test_portable_verification_never_calls_docker_or_writes_results(self):
        real_command = verifier.command
        def git_only(root, *args):
            self.assertEqual(args[0], "git", "Portable verification must not need Docker")
            return real_command(root, *args)
        before = {p.relative_to(self.root): p.read_bytes()
                  for p in self.root.rglob("*") if p.is_file() and ".git" not in p.parts}
        with patch.object(verifier, "command", side_effect=git_only):
            result = verifier.verify(self.root)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["project_volumes"]["status"], "NOT_REQUESTED")
        self.assertEqual(result["original_host_audit"]["status"], "NOT_REQUESTED")
        after = {p.relative_to(self.root): p.read_bytes()
                 for p in self.root.rglob("*") if p.is_file() and ".git" not in p.parts}
        self.assertEqual(before, after)

    def test_clean_install_with_only_project_volumes_and_custom_names(self):
        real_command = verifier.command
        def commands(root, *args):
            return self.docker(root, *args) if args[0] == "docker" else real_command(root, *args)
        with patch.object(verifier, "command", side_effect=commands):
            result = verifier.verify(self.root, check_volumes=True)
        self.assertEqual(result["project_volumes"]["status"], "PASS")
        self.assertEqual({v["name"] for v in result["project_volumes"]["volumes"]},
                         {"custom-broker-storage", "custom-lake-storage"})

    def test_unchanged_lf_and_crlf_checkouts_pass(self):
        for newline in [b"\n", b"\r\n"]:
            with self.subTest(newline=newline):
                (self.root / self.text_name).write_bytes(self.text.replace(b"\n", newline))
                result = verifier.verify_integrity(self.root, self.baseline)
                self.assertTrue(result["protected_content_unchanged"])

    def test_modified_text_detected_with_either_line_ending(self):
        for newline in [b"\n", b"\r\n"]:
            with self.subTest(newline=newline):
                data = self.text.replace(b"unchanged", b"modified").replace(b"\n", newline)
                (self.root / self.text_name).write_bytes(data)
                with self.assertRaisesRegex(verifier.VerificationError, "Modified protected text"):
                    verifier.verify_integrity(self.root, self.baseline)

    def test_binary_line_ending_modification_is_detected(self):
        (self.root / self.binary_name).write_bytes(self.binary.replace(b"\r\n", b"\n"))
        with self.assertRaisesRegex(verifier.VerificationError, "Modified protected binary"):
            verifier.verify_integrity(self.root, self.baseline)

    def test_ascii_only_pdf_is_still_compared_as_binary(self):
        name = "docs/ascii-report.pdf"
        data = b"%PDF-1.4\r\nASCII-only PDF contents\r\n%%EOF\r\n"
        (self.root / name).write_bytes(data)
        self.git("-c", "core.autocrlf=false", "add", "--", name)
        self.baseline["commit"] = self.git("write-tree").decode().strip()
        self.baseline["sha256"][name] = hashlib.sha256(data).hexdigest()
        verifier.verify_integrity(self.root, self.baseline)
        (self.root / name).write_bytes(data.replace(b"\r\n", b"\n"))
        with self.assertRaisesRegex(verifier.VerificationError, "Modified protected binary.*ascii-report.pdf"):
            verifier.verify_integrity(self.root, self.baseline)

    def test_missing_protected_file_is_detected(self):
        (self.root / self.text_name).unlink()
        with self.assertRaisesRegex(verifier.VerificationError, "Missing protected file"):
            verifier.verify_integrity(self.root, self.baseline)

    def test_missing_project_volume_only_fails_requested_runtime_check(self):
        self.volumes = self.volumes[:1]
        real_command = verifier.command
        def commands(root, *args):
            return self.docker(root, *args) if args[0] == "docker" else real_command(root, *args)
        with patch.object(verifier, "command", side_effect=commands):
            self.assertEqual(verifier.verify(self.root)["status"], "PASS")
            with self.assertRaisesRegex(verifier.VerificationError, "Missing required project volume.*minio-data"):
                verifier.verify(self.root, check_volumes=True)

    def test_wrong_volume_ownership_label_is_detected(self):
        self.volumes[0]["Labels"]["com.docker.compose.volume"] = "another-logical-volume"
        with patch.object(verifier, "command", side_effect=self.docker):
            with self.assertRaisesRegex(verifier.VerificationError, "ownership labels.*kafka-data"):
                verifier.check_project_volumes(self.root)

    def test_empty_project_volume_inventory_is_reported_without_inspect(self):
        self.volumes = []
        with patch.object(verifier, "command", side_effect=self.docker) as run:
            with self.assertRaisesRegex(verifier.VerificationError, "Missing required project volume.*kafka-data"):
                verifier.check_project_volumes(self.root)
        self.assertFalse(any(call.args[1:4] == ("docker", "volume", "inspect")
                             for call in run.call_args_list))

    def test_original_host_audit_alone_requires_old_global_inventory(self):
        (self.root / self.text_name).write_bytes(self.text.replace(b"\n", b"\r\n"))
        with patch.object(verifier, "command", side_effect=self.docker):
            with self.assertRaisesRegex(verifier.VerificationError, "Original-host inventory volumes missing"):
                verifier.audit_original_host(self.root, self.baseline)

    def test_original_host_audit_preserves_exact_legacy_hash_semantics(self):
        # LF is valid portably, but deliberately differs from the CRLF host snapshot.
        verifier.verify_integrity(self.root, self.baseline)
        with self.assertRaisesRegex(verifier.VerificationError, "Original-host byte hashes differ"):
            verifier.audit_original_host(self.root, self.baseline)


if __name__ == "__main__":
    unittest.main()

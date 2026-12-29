"""Verify saved Part 5 evidence and Jalon 1 integrity without Docker by default.

--check-project-volumes adds a read-only Compose volume/label check.
--audit-original-host checks the original byte hashes and host volume inventory.
Neither mode reruns Spark. Results are written only with an explicit --output.
"""
import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROTECTED_PREFIXES = ("notebooks/", "data/", "docs/", "producer/")


class VerificationError(ValueError):
    """An evidence, integrity or requested persistence check failed."""


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def command(root, *args):
    return subprocess.run(args, cwd=root, capture_output=True, check=True).stdout


def verify_recorded_evidence(out):
    result = json.loads((out / "validation.json").read_text(encoding="utf-8"))
    require(result["status"] == "PASS", "Recorded runtime validation did not pass")
    runtime = (out / "runtime.txt").read_text(encoding="utf-8")
    require("PART5_RESULT " in runtime and "WATERMARK_PASS " in runtime,
            "Runtime verdicts missing from saved log")
    tables = re.findall(r"\+[-+]+\+\n\|city\s*\|status\s*\|count[^\n]*\n\+[-+]+\+\n((?:\|[^\n]*\n)+)\+[-+]+\+", runtime)
    require(len(tables) >= 2, "Need multiple native complete-mode console batches")
    last = {}
    for line in tables[-1].splitlines():
        city, status, count = [s.strip() for s in line.strip("|").split("|")]
        last[(city, status)] = int(count)
    expected = {(r["city"], r["status"]): r["count"] for r in result["live"]["counts"]}
    require(last == expected, "Saved console counts differ from the recorded batch counts")
    require(sum(last.values()) == result["live"]["bronze_rows"], "Console/Bronze totals differ")
    require({s for _, s in last} == {"CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"},
            "Saved console does not contain all four statuses")
    progress = json.loads((out / "live-progress.json").read_text(encoding="utf-8"))
    for name, ids in result["live"]["data_batches"].items():
        require(len(ids) >= 2, f"Need multiple data batches for {name}")
        require(ids == [p["batchId"] for p in progress[name] if p["numInputRows"] > 0],
                f"Saved batch IDs differ for {name}")
    stages = json.loads((out / "watermark-stages.json").read_text(encoding="utf-8"))
    require([s["dropped_total"] for s in stages] == [0, 0, 1, 1, 1],
            "Saved watermark rejection sequence differs")
    return {"native_console_counts_match_batch": True, "console_total": sum(last.values()),
            "recorded_run_id": result["run_id"]}


def protected_paths(baseline):
    return sorted(name for name in baseline["sha256"] if name.startswith(PROTECTED_PREFIXES))


def is_text(name, blob):
    # The protected report/screenshots are binary formats, even if a particular
    # PDF happens to contain only ASCII bytes and no NUL characters.
    if Path(name).suffix.lower() in {".pdf", ".png"}:
        return False
    if b"\0" in blob:
        return False
    try:
        blob.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def verify_integrity(root, baseline):
    """Use the recorded Git revision, not HEAD or platform-specific checkout hashes.

    Text is Git blob content with only CRLF -> LF normalization. No whitespace,
    encoding or lone-CR changes are ignored. Binary bytes must match exactly.
    The legacy SHA-256 snapshot remains reserved for the original-host audit.
    """
    tree = command(root, "git", "ls-tree", "-r", "-z", baseline["commit"])
    blobs = {}
    for entry in tree.split(b"\0"):
        if entry:
            metadata, path = entry.split(b"\t", 1)
            mode, kind, oid = metadata.split()
            if kind == b"blob":
                blobs[path.decode("utf-8")] = oid.decode("ascii")
    files = []
    for name in protected_paths(baseline):
        require(name in blobs, f"Protected file absent from baseline Git revision: {name}")
        require((root / name).is_file(), f"Missing protected file: {name}")
        reference = command(root, "git", "cat-file", "blob", blobs[name])
        current = (root / name).read_bytes()
        text = is_text(name, reference)
        same = (current.replace(b"\r\n", b"\n") == reference.replace(b"\r\n", b"\n")
                if text else current == reference)
        require(same, f"Modified protected {'text' if text else 'binary'} file: {name}")
        files.append({"path": name, "baseline_blob": blobs[name],
                      "comparison": "git-text-crlf-normalized" if text else "binary-exact"})
    return {"baseline_revision": baseline["commit"], "protected_file_count": len(files),
            "protected_content_unchanged": True, "files": files}


def check_project_volumes(root):
    """Resolve names from Compose config, then require matching ownership labels."""
    config = json.loads(command(root, "docker", "compose", "config", "--format", "json"))
    project = config["name"]
    # Check only declared volumes actually mounted by a service, excluding
    # unrelated volumes elsewhere on the host and unused Compose declarations.
    required = {mount["source"] for service in config["services"].values()
                for mount in service.get("volumes", []) if mount["type"] == "volume"}
    names = command(root, "docker", "volume", "ls", "--filter",
                    f"label=com.docker.compose.project={project}", "--format", "{{.Name}}")
    existing = names.decode("utf-8").splitlines()
    volumes = (json.loads(command(root, "docker", "volume", "inspect", *existing))
               if existing else [])
    checked = []
    for logical in sorted(required):
        definition = config["volumes"][logical]
        require(not definition.get("external"),
                f"External volume needs an explicit ownership policy: {logical}")
        name = definition["name"]
        require(any(volume["Name"] == name
                    and (volume.get("Labels") or {}).get("com.docker.compose.project") == project
                    and (volume.get("Labels") or {}).get("com.docker.compose.volume") == logical
                    for volume in volumes),
                f"Missing required project volume or ownership labels: {logical} ({name})")
        checked.append({"logical_name": logical, "name": name})
    return {"status": "PASS", "project": project, "volumes": checked,
            "scope": "volume existence and Compose labels only; no data/recovery test"}


def audit_original_host(root, baseline):
    """Optional audit of the original machine's exact bytes and global inventory."""
    protected = {name: digest for name, digest in baseline["sha256"].items()
                 if name.startswith(PROTECTED_PREFIXES)}
    mismatches = [name for name, digest in protected.items()
                  if hashlib.sha256((root / name).read_bytes()).hexdigest() != digest]
    require(not mismatches, f"Original-host byte hashes differ: {', '.join(mismatches)}")
    volumes = command(root, "docker", "volume", "ls", "--format", "{{.Name}}")
    missing = sorted(set(baseline["initial_volumes"]) - set(volumes.decode("utf-8").splitlines()))
    require(not missing, f"Original-host inventory volumes missing: {', '.join(missing)}")
    return {"status": "PASS", "original_hashes_unchanged": True,
            "initial_volumes_retained": len(baseline["initial_volumes"]),
            "scope": "original host only; not a portable project requirement"}


def verify(root=ROOT, *, check_volumes=False, original_host=False):
    baseline = json.loads((root / "docs/jalon2-baseline.json").read_text(encoding="utf-8"))
    verdict = {"status": "PASS", "evidence": verify_recorded_evidence(root / "notebooks/results/part5"),
               "integrity": verify_integrity(root, baseline),
               "project_volumes": {"status": "NOT_REQUESTED"},
               "original_host_audit": {"status": "NOT_REQUESTED"},
               "historical_jalon1_regression": "NOT_RUN_DATA_ABSENT"}
    if check_volumes:
        verdict["project_volumes"] = check_project_volumes(root)
    if original_host:
        verdict["original_host_audit"] = audit_original_host(root, baseline)
    return verdict


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check-project-volumes", action="store_true",
                      help="also check project volume names and ownership labels from Compose")
    mode.add_argument("--audit-original-host", action="store_true",
                      help="also audit the original host's exact hashes and volume inventory")
    parser.add_argument("--output", type=Path, help="explicit JSON result destination; default: stdout only")
    args = parser.parse_args()
    try:
        verdict = verify(check_volumes=args.check_project_volumes, original_host=args.audit_original_host)
    except (VerificationError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"Verification failed: {exc}\n")
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(verdict, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(verdict, indent=2))


if __name__ == "__main__":
    main()

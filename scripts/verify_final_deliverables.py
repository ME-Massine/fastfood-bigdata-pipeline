"""Static final checks only: links, numbers, preservation, PDF and commands.

Does not launch Spark, Docker services, producers or recovery tests.
"""
import ast
from decimal import Decimal
import hashlib
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import subprocess
from urllib.parse import unquote, urlparse

from pypdf import PdfReader

try:  # Both `python scripts/...` and imports by unittest are supported.
    from .verify_part5_evidence import command, is_text, require
except ImportError:
    from verify_part5_evidence import command, is_text, require

ROOT = Path(__file__).resolve().parents[1]


def load(path):
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def snapshot_digest(snapshot):
    """Bind the original manifest independently of its checkout line endings."""
    encoded = json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def verify_protected_inputs(root=ROOT, *, snapshot=None, reference=None):
    """Compare baseline files to Git; retain a fixed reference for later additions.

    ce22c36 owns the merged Part 5 files. Phase 3/4 additions are absent from
    that tree, so their references were derived once from the unchanged Phase 5
    input snapshot. Never regenerate that reference from a checkout under test.
    Only CRLF -> LF is ignored for UTF-8 text; binary bytes remain exact.
    """
    if snapshot is None:
        snapshot = json.loads((root / "docs/final/preserved-inputs.json").read_text(encoding="utf-8"))
    if reference is None:
        reference = json.loads((root / "docs/final/preservation-reference.json").read_text(encoding="utf-8"))
    require(snapshot_digest(snapshot) == reference["snapshot_digest"],
            "The original protected-input manifest changed")
    tree = command(root, "git", "ls-tree", "-r", "-z", reference["commit"])
    blobs = {}
    for entry in tree.split(b"\0"):
        if entry:
            metadata, path = entry.split(b"\t", 1)
            _, kind, oid = metadata.split()
            if kind == b"blob":
                blobs[path.decode("utf-8")] = oid.decode("ascii")
    additions = reference["additions"]
    require(set(additions) == set(snapshot) - set(blobs),
            "The supplemental reference must cover exactly the post-baseline inputs")
    files, normalized_legacy = [], []
    for name, original_digest in snapshot.items():
        path = root / name
        require(path.is_file(), f"Missing protected file: {name}")
        current = path.read_bytes()
        if name in blobs:
            expected = command(root, "git", "cat-file", "blob", blobs[name])
            text = is_text(name, expected)
            same = (current.replace(b"\r\n", b"\n") == expected.replace(b"\r\n", b"\n")
                    if text else current == expected)
            source = "git-blob"
            if text and hashlib.sha256(expected).hexdigest() != original_digest:
                normalized_legacy.append(name)
        else:
            record = additions[name]
            require(record["kind"] in {"text", "binary"}, f"Unknown input kind: {name}")
            text = record["kind"] == "text"
            require(not text or is_text(name, current), f"Protected text is no longer UTF-8 text: {name}")
            same = (hashlib.sha256(current.replace(b"\r\n", b"\n")).hexdigest() == record["sha256_lf"]
                    if text else hashlib.sha256(current).hexdigest() == original_digest)
            source = "preserved-phase5-input"
        require(same, f"Modified protected {'text' if text else 'binary'} file: {name}")
        files.append({"path": name, "source": source,
                      "comparison": "text-crlf-normalized" if text else "binary-exact"})
    return {"baseline_revision": reference["commit"], "protected_file_count": len(files),
            "git_blob_files": len(files) - len(additions), "supplemental_files": len(additions),
            "legacy_false_positives_eliminated": len(normalized_legacy),
            "legacy_false_positive_paths": normalized_legacy,
            "protected_content_unchanged": True, "files": files}


def slug(text):
    text = re.sub(r"[^\w\s-]", "", text.lower(), flags=re.UNICODE)
    return re.sub(r"\s", "-", text.strip())


def markdown_links(path):
    source = path.read_text(encoding="utf-8")
    plain = re.sub(r"```.*?```", "", source, flags=re.DOTALL)
    checked = []
    for href in re.findall(r"\[[^\]]*\]\(([^)]+)\)", plain):
        parsed = urlparse(href)
        if parsed.scheme:
            continue
        dest = (path.parent / unquote(parsed.path)).resolve() if parsed.path else path
        assert dest.exists(), (path, href)
        if parsed.fragment and dest.suffix == ".md":
            text = dest.read_text(encoding="utf-8")
            anchors = {slug(m) for m in re.findall(r"^#+\s+(.+)$", text, re.MULTILINE)}
            assert unquote(parsed.fragment) in anchors, (href, anchors)
        checked.append(href)
    return checked


class Tables(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tables, self.current, self.row, self.cell = [], None, None, None
    def handle_starttag(self, tag, attrs):
        if tag == "table": self.current = []
        elif tag == "tr": self.row = []
        elif tag in {"td", "th"}: self.cell = []
    def handle_data(self, data):
        if self.cell is not None: self.cell.append(data)
    def handle_endtag(self, tag):
        if tag in {"td", "th"} and self.cell is not None:
            self.row.append("".join(self.cell).strip()); self.cell = None
        elif tag == "tr" and self.row is not None:
            self.current.append(self.row); self.row = None
        elif tag == "table" and self.current is not None:
            self.tables.append(self.current); self.current = None


def number(value):
    return Decimal(value.replace(" ", "").replace("\u00a0", "").replace(",", "."))


def verify_defense_commands(source):
    """Validate embedded Python and its production API calls without Spark."""
    blocks = re.findall(r"(?ms)^\$demoCode = @'\n(.*?)^'@\s*$", source)
    require(len(blocks) == 1, "Expected one prepared live streaming driver")
    blocks += re.findall(r'python -c "([^"]+)"', source)
    api_calls = []
    for block in blocks:
        tree = ast.parse(block)
        imports = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in {
                    "common.schemas", "common.streaming", "part5_streaming", "part6_pipeline"}:
                path = ROOT / "notebooks" / (node.module.replace(".", "/") + ".py")
                module = ast.parse(path.read_text(encoding="utf-8"))
                definitions = {n.name: n for n in module.body if isinstance(n, ast.FunctionDef)}
                constants = {t.id for n in module.body if isinstance(n, ast.Assign)
                             for t in n.targets if isinstance(t, ast.Name)}
                for alias in node.names:
                    require(alias.name in definitions or alias.name in constants,
                            f"Unknown documented import: {node.module}.{alias.name}")
                    if alias.name in definitions:
                        imports[alias.asname or alias.name] = definitions[alias.name]
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in imports:
                definition = imports[node.func.id]
                positional = definition.args.posonlyargs + definition.args.args
                allowed = {arg.arg for arg in positional + definition.args.kwonlyargs}
                supplied = {kw.arg for kw in node.keywords}
                require(supplied <= allowed, f"Unknown documented keyword: {node.func.id}, {supplied - allowed}")
                require(len(node.args) <= len(positional), f"Too many documented arguments: {node.func.id}")
                supplied |= {arg.arg for arg in positional[:len(node.args)]}
                required = {arg.arg for arg in positional[:len(positional) - len(definition.args.defaults)]}
                required |= {arg.arg for arg, default in zip(definition.args.kwonlyargs, definition.args.kw_defaults)
                             if default is None}
                require(required <= supplied, f"Missing documented argument: {node.func.id}")
                api_calls.append(node.func.id)
    intervals = re.findall(r"(?m)^\| (\d+:\d+)–(\d+:\d+) \|", source)
    seconds = lambda value: sum(int(n) * factor for n, factor in zip(value.split(":"), (60, 1)))
    require(intervals and intervals[0][0] == "0:00" and intervals[-1][1] == "10:00",
            "Defense must cover exactly ten minutes")
    require(all(end == following for (_, end), (following, _) in zip(intervals, intervals[1:])),
            "Defense schedule has a gap or overlap")
    require(all(seconds(end) > seconds(start) for start, end in intervals), "Invalid defense interval")
    live = blocks[0]
    require("s3a://lake/demonstrations/soutenance/" in live
            and "checkpoint_root=checkpoint" in live and "topic=demo_id" in live,
            "Live demonstration must isolate topic, outputs and checkpoints")
    require(all(marker in live for marker in ("DEMO_READY", "DEMO_PROGRESS", "DEMO_SILVER_ROWS")),
            "Live progress signals missing")
    return {"python_blocks_parsed": len(blocks), "production_api_calls_checked": api_calls,
            "schedule_seconds": 600, "streaming_executed": False}


def main():
    out = ROOT / "docs/final"
    preservation = verify_protected_inputs()
    pdf = PdfReader(ROOT / "docs/rapport-final.pdf")
    assert len(pdf.pages) == 10
    texts = [page.extract_text() for page in pdf.pages]
    assert all(f"{i} / 10" in text for i, text in enumerate(texts, 1))
    assert all(abs(float(p.mediabox.width) - 595.28) < 1 and
               abs(float(p.mediabox.height) - 841.89) < 1 for p in pdf.pages)
    for part, page in [("1.", 2), ("2.", 3), ("3.", 4), ("4.", 6), ("5.", 7), ("6.", 8)]:
        assert part in texts[page - 1]
    for figure in range(1, 11):
        assert f"Fig. {figure}" in "\n".join(texts), figure
    source = (ROOT / "docs/rapport-final.html").read_text(encoding="utf-8")
    tables = Tables(); tables.feed(source)
    cities = next(t for t in tables.tables if t[0] == ["Ville", "CA (MAD)", "Cmd.", "Panier"])
    assert len(cities) == 5
    for actual, expected in zip(cities[1:], load("notebooks/results/part2.json")["city_stats"]):
        assert actual[0] == expected["ville"]
        assert [number(x) for x in actual[1:]] == [Decimal(str(expected[k])) for k in ("ca_mad", "nb_commandes", "panier_moyen_mad")]
    gold_table = next(t for t in tables.tables if t[0][0].startswith("Gold finalisé"))
    gold = load("notebooks/results/phase4/recovery-a/gold-rows.json")
    assert len(gold_table) == len(gold) + 2
    for actual, expected in zip(gold_table[1:-1], gold):
        assert actual[0].startswith(expected["city"])
        assert [number(x) for x in actual[1:]] == [Decimal(str(expected[k])) for k in ("order_count", "delivered_count", "revenue_mad")]
    totals = [sum(Decimal(str(r[k])) for r in gold) for k in ("order_count", "delivered_count", "revenue_mad")]
    assert [number(x) for x in gold_table[-1][1:]] == totals
    phase4 = load("notebooks/results/phase4/recovery-a/phase4-summary.json")
    assert phase4["kafka_records"] - phase4["business_duplicates"] == phase4["final_silver_rows"]
    assert sum(phase4["final_offsets"].values()) == phase4["kafka_records"]
    recovery = load("notebooks/results/phase4/recovery-a/validation.json")
    assert recovery["final"]["checkpoint"]["source_offsets"][recovery["topic"]] == phase4["final_offsets"]
    part5 = load("notebooks/results/part5/validation.json")
    assert len(part5["live"]["counts"]) == 16
    assert sum(r["count"] for r in part5["live"]["counts"]) == 480
    assert part5["watermark"]["dropped_total"] == 1
    md = [ROOT / p for p in ("README.md", "docs/soutenance-10-min.md", "docs/verification-finale.md")]
    checked_links = {p.relative_to(ROOT).as_posix(): markdown_links(p) for p in md}
    # Check actual documented script targets and CLI flags using syntax trees,
    # without importing modules or running their Spark-capable main functions.
    all_docs = "\n".join(p.read_text(encoding="utf-8") for p in md)
    targets = set(re.findall(r"(?<![\w/])(?:/workspace/notebooks/)?(part[56]_[a-z_]+\.py|validate_(?:part6|phase4)\.py)", all_docs))
    targets |= set(re.findall(r"(scripts/[a-z0-9_]+\.py)", all_docs))
    targets |= set(re.findall(r"(?:/workspace/)?(producer/(?:production_producer|producer)\.py)", all_docs))
    parsed = []
    flag_checks = []
    for target in sorted(targets):
        path = ROOT / target if "/" in target else ROOT / "notebooks" / target
        assert path.exists(), target
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path)); parsed.append(target)
        allowed = {arg.value for node in ast.walk(tree) if isinstance(node, ast.Call)
                   and isinstance(node.func, ast.Attribute) and node.func.attr == "add_argument"
                   for arg in node.args if isinstance(arg, ast.Constant)
                   and isinstance(arg.value, str) and arg.value.startswith("--")}
        for line in all_docs.splitlines():
            if target in line and line.strip().startswith(("python ", "docker ")):
                arguments = line.split(target, 1)[1]
                used = set(re.findall(r"--[a-z][a-z-]*", arguments))
                assert used <= allowed | {"--help"}, (target, used, allowed)
                flag_checks.append({"script": target, "options": sorted(used)})
    defense = verify_defense_commands((ROOT / "docs/soutenance-10-min.md").read_text(encoding="utf-8"))
    pdf_links = 0
    for page in pdf.pages:
        for ref in page.get("/Annots", []):
            uri = ref.get_object().get("/A", {}).get("/URI")
            if uri and not urlparse(uri).scheme:
                assert (ROOT / "docs" / unquote(urlparse(uri).path)).resolve().exists(), uri
                pdf_links += 1
            assert not (uri and str(uri).startswith("file:")), uri
    subprocess.run(["git", "diff", "--check"], cwd=ROOT, check=True)
    result = {"status": "PASS", "pdf_pages": 10, "cover_counted": True,
              "required_figures": 10, "protected_inputs_unchanged": preservation["protected_file_count"],
              "preservation": {k: v for k, v in preservation.items()
                               if k not in {"files", "legacy_false_positive_paths"}},
              "local_markdown_links": sum(len(x) for x in checked_links.values()),
              "portable_pdf_links": pdf_links, "script_targets_syntax_checked": parsed,
              "documented_cli_option_checks": len(flag_checks),
              "defense_python_commands_parsed": defense["python_blocks_parsed"],
              "defense_commands": defense,
              "historical_and_recovery_tables_match_json": True,
              "phase3_phase4_distinguished": True, "runtime_tests_repeated": False,
              "details": checked_links}
    (out / "static-checks.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({k:v for k,v in result.items() if k != "details"}, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()

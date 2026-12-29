"""Host-side screenshots of actual saved Part 5 evidence, plus a PDF annex.

Optional host dependency: pip install playwright==1.66.1
Uses installed Microsoft Edge; no runtime image or Jalon 1 files are changed.
Run from the repository root after a successful validate_part5.py execution.
"""
import html
import json
import re
import subprocess
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "notebooks/results/part5"
SHOTS = ROOT / "docs/screenshots/part5"


def page(title, source, body):
    return ("<!doctype html><html lang='fr'><meta charset='utf-8'>"
            "<style>body{font-family:Arial;margin:28px;color:#18212c}"
            "h1{font-size:23px}h2{font-size:18px}pre{font:12px Consolas,monospace;"
            "background:#f1f4f7;padding:16px;white-space:pre;line-height:1.4}"
            "p,li{line-height:1.5}img{max-width:100%}@media print{pre{white-space:pre-wrap;"
            "overflow-wrap:anywhere;font-size:8px}body{margin:10px;font-size:10px}"
            "h1{font-size:18px}h2{font-size:13px}}</style>"
            f"<h1>{html.escape(title)}</h1><p>Source : {html.escape(source)}. "
            "Vue de résultats réellement enregistrés ; aucun résultat simulé.</p>" + body + "</html>")


def main():
    result = json.loads((RESULTS / "validation.json").read_text(encoding="utf-8"))
    assert result["status"] == "PASS", result
    runtime = (RESULTS / "runtime.txt").read_text(encoding="utf-8")
    # Capture native console tables exactly as emitted. Headers/batches can
    # interleave because the required console queries execute concurrently.
    tables = re.findall(r"\+[-+]+\+\n\|[^\n]+\n\+[-+]+\+\n(?:\|[^\n]*\n)+\+[-+]+\+", runtime)
    counts = [t for t in tables if re.search(r"\|city\s*\|status\s*\|count", t)]
    raw = [t for t in tables if "raw_json" in t]
    assert len(counts) >= 2 and raw, "Native console tables missing"
    stages = json.loads((RESULTS / "watermark-stages.json").read_text(encoding="utf-8"))
    SHOTS.mkdir(parents=True, exist_ok=True)
    views = {
        "console-complete": page("Console complete : micro-batches successifs", "runtime.txt / live-progress.json",
            "<p>Tables natives consécutives ; les Batch IDs exacts par requête sont dans live-progress.json.</p>" +
            "".join(f"<pre>{html.escape(t)}</pre>" for t in counts[-3:])),
        "console-append": page("Console append : événements Kafka typés", "runtime.txt",
            f"<pre>{html.escape(raw[-1])}</pre>"),
        "watermark": page("Watermark 10 minutes : rejet observé et conservation Bronze", "watermark-stages.json / validation.json",
            "".join("<h2>" + html.escape(s["stage"]) + "</h2><pre>" + html.escape(json.dumps({
                "watermark": s["watermark"], "dropped_total": s["dropped_total"],
                "finalized_rows": s["finalized_rows"]}, indent=2)) + "</pre>" for s in stages) +
            f"<pre>{html.escape(json.dumps(result['watermark'], indent=2))}</pre>"),
        "bronze-listing": page("MinIO : fichiers JSON Bronze et checkpoints", "minio-listing.txt",
            f"<pre>{html.escape((RESULTS / 'minio-listing.txt').read_text(encoding='utf-8'))}</pre>"),
    }
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        tab = browser.new_page(viewport={"width": 1280, "height": 900}, device_scale_factor=1)
        for name, content in views.items():
            artifact = SHOTS / f"{name}.html"
            artifact.write_text(content, encoding="utf-8")
            tab.set_viewport_size({"width": 4200 if name == "console-append" else 1280, "height": 900})
            tab.goto(artifact.as_uri())
            tab.screenshot(path=str(SHOTS / f"{name}.png"), full_page=True)
        # Render the editable report with the container's existing Markdown
        # dependency; no additional library is needed in the runtime image.
        source = (ROOT / "docs/partie5-structured-streaming.md").read_text(encoding="utf-8")
        render = subprocess.run(["docker", "compose", "exec", "-T", "jupyter", "python", "-c",
            "import sys,mistune; print(mistune.html(sys.stdin.read()))"],
            input=source, text=True, encoding="utf-8", capture_output=True, check=True, cwd=ROOT)
        report = ROOT / "docs/partie5-structured-streaming.html"
        report.write_text(page("Rapport Partie 5", "rapport Markdown et preuves du run " + result["run_id"],
            render.stdout + "<h2>Résultats effectifs</h2><pre>" + html.escape(json.dumps(result, indent=2)) +
            "</pre><h2>Captures des consoles</h2><img src='screenshots/part5/console-complete.png'>" +
            "<h2>Watermark : preuve mesurée</h2><img src='screenshots/part5/watermark.png'>" +
            "<h2>Bronze : fichiers persistés</h2><img src='screenshots/part5/bronze-listing.png'>"), encoding="utf-8")
        tab.goto(report.as_uri())
        tab.pdf(path=str(ROOT / "docs/partie5-structured-streaming.pdf"), format="A4",
                print_background=True, margin={"top": "12mm", "bottom": "12mm", "left": "12mm", "right": "12mm"})
        browser.close()
    print("Evidence screenshots saved to", SHOTS)


if __name__ == "__main__":
    main()

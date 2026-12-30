"""Screenshots of actual Phase 4 command output and recorded runtime evidence.

No PDF/report consolidation. Browser renders clearly labelled read-only evidence
views, not a mock MinIO/Spark interface. Existing Part 1/5/6 evidence is untouched.
Requires the host's existing Playwright and Microsoft Edge installations.
"""
import argparse
import hashlib
import html
import json
from pathlib import Path
import re

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]


def pre(text):
    return "<pre>" + html.escape(text) + "</pre>"


def table(records, columns=None):
    if not records:
        return "<p>Aucune ligne.</p>"
    columns = columns or list(records[0])
    return ("<table><thead><tr>" + "".join("<th>" + html.escape(c) + "</th>" for c in columns)
            + "</tr></thead><tbody>" + "".join("<tr>" + "".join("<td>" + html.escape(str(r.get(c)))
             + "</td>" for c in columns) + "</tr>" for r in records) + "</tbody></table>")


def document(title, sources, body, run_id):
    return ("<!doctype html><html lang='fr'><meta charset='utf-8'><style>"
            "body{font:15px Arial,sans-serif;margin:28px;color:#17242e}h1{font-size:25px}"
            "h2{font-size:19px}pre{font:12px Consolas,monospace;line-height:1.45;"
            "background:#f1f4f6;padding:16px;white-space:pre-wrap;overflow-wrap:anywhere}"
            "table{border-collapse:collapse;margin:16px 0;font-size:13px}"
            "th,td{padding:8px;border:1px solid #bac6ce;text-align:left}"
            "th{background:#e7eef3}p{line-height:1.5}.source{color:#435866}</style>"
            f"<h1>{html.escape(title)}</h1><p class='source'>Run {html.escape(run_id)}<br>"
            f"Sources : {html.escape(sources)}</p>"
            "<p>Capture navigateur d'une vue des preuves réellement enregistrées. "
            "Les sorties de commandes sont reproduites telles quelles ; aucune interface "
            "d'exploitation n'est simulée.</p>" + body + "</html>")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--output", type=Path, help="new screenshot folder, never overwritten")
    parser.add_argument("--only", help="capture one named evidence view")
    args = parser.parse_args()
    out = args.results.resolve()
    def read(name):
        return (out / name).read_text(encoding="utf-8")
    def load(name):
        return json.loads(read(name))
    result, persistence = load("validation.json"), load("persistence.json")
    assert result["status"] == persistence["status"] == "PASS"
    assert (out / "consumer-groups.txt").exists()
    run_id = result["run_id"]
    shots = args.output.resolve() if args.output else ROOT / "docs/screenshots/phase4" / run_id
    shots.mkdir(parents=True, exist_ok=False)
    snapshots = [result[k] for k in ("before", "caught_up", "after_catchup", "final")]
    recovery = [{"étape": s["label"], "UTC": s["utc"],
                 "Kafka fins exclusives p0/p1/p2": "/".join(str(s["kafka_end_offsets"][str(i)]) for i in range(3)),
                 "Spark offsets committés p0/p1/p2": "/".join(str(s["checkpoint"]["source_offsets"][result["topic"]][str(i)]) for i in range(3)),
                 "batch": s["checkpoint"]["last_committed_batch"],
                 "Silver": s["silver_rows"], "Gold": s["gold_rows"]} for s in snapshots]
    restart = load("producer-restart.json")
    restart_rows = [{"namespace": r["namespace"], "événements Kafka": r["source_events"],
                     "commandes distinctes": len(r["order_ids"])} for r in restart["runs"]]
    gold, sliding, sessions = load("gold-rows.json"), load("sliding-rows.json"), load("sessions-rows.json")
    # Native tables from the original Spark show(), without reconstructed text.
    runtime = out.parent / f"runtime-{out.name}.txt"
    native = re.findall(r"\+[-+]+\+\n\|[^\n]+\n\+[-+]+\+\n(?:\|[^\n]*\n)+\+[-+]+\+",
                        runtime.read_text(encoding="utf-8"))
    history_native = [t for t in native if "operationMetrics" in t]
    assert history_native, "Actual DESCRIBE HISTORY output missing"
    lake_lines = read("lake-listing.txt").splitlines()
    lake_excerpt = []
    for needle in ("bronze/orders_raw/", f"validation/phase4/{run_id}/silver/",
                   f"validation/phase4/{run_id}/gold/"):
        matching = [line for line in lake_lines if needle in line]
        assert matching, needle
        lake_excerpt.extend(matching[:3])
    views = {
        "lake-layers-listing": ("Lake — Bronze conservé et Silver/Gold isolés", "lake-listing.txt",
                                "<p>Extrait exact : trois premières lignes de chacune des trois couches. "
                                "Le listing intégral est conservé dans le fichier source.</p>"
                                + pre("\n".join(lake_lines[:2] + lake_excerpt))),
        "silver-minio-listing": ("Silver Parquet — sortie MinIO", "silver-listing.txt", pre(read("silver-listing.txt"))),
        "gold-minio-listing": ("Gold Delta — fichiers et journal transactionnel", "gold-listing.txt", pre(read("gold-listing.txt"))),
        "delta-history": ("DESCRIBE HISTORY — sortie Spark réelle", "runtime-recovery-a.txt / delta-history.json",
                          pre("DESCRIBE HISTORY delta.`" + result["root"] + "/gold/kpi_city_10min`") +
                          "".join(pre(t) for t in history_native)),
        "window-results": ("Résultats réconciliés — trois types de fenêtres", "gold-rows.json / sliding-rows.json / sessions-rows.json",
                           f"<h2>Tumbling : {len(gold)} lignes, {result['gold_revenue_mad']} MAD livrés</h2>" + table(gold)
                           + f"<h2>Sliding : {len(sliding)} lignes (16 premières ci-dessous)</h2>" + table(sliding[:16])
                           + f"<h2>Sessions : {len(sessions)} lignes (6 premières ci-dessous)</h2>" + table(sessions[:6])),
        "recovery-progress": ("Interruption réelle et rattrapage du checkpoint", "validation.json / stopped-before.json / caught-up.json / final.json",
                              pre(json.dumps(result["interruption"], indent=2)) + table(recovery)
                              + pre(json.dumps({k: result[k] for k in ["kafka_rows", "unique_valid_events", "business_duplicates",
                                       "silver_rows", "unintended_missing_events", "unintended_duplicate_events"]}, indent=2))),
        "kafka-consumer-groups": ("Kafka consumer groups — offsets du groupe d'observation", "consumer-groups.txt / observer-commit.json",
                                  "<p>Ce groupe est un observateur séparé. Ses commits ne sont pas les offsets Spark.</p>"
                                  + pre(read("consumer-groups.txt"))),
        "producer-restart": ("Deux processus réels — identifiants disjoints", "producer-first.txt / producer-restarted.txt / producer-restart.json",
                             table(restart_rows) + pre(json.dumps({"full_ids_disjoint": restart["full_ids_disjoint"],
                              "overlapping_legacy_suffixes_first_12": restart["overlapping_legacy_suffixes"][:12]}, indent=2))
                             + pre(read("producer-first.txt") + "\n" + read("producer-restarted.txt"))),
        "persistence-checkpoints": ("Persistance après redémarrage Kafka / MinIO", "infra-restart.txt / persistence.json",
                                    pre(read("infra-restart.txt")) + table([
                                        {"table": name, **info} for name, info in persistence["tables"].items()])
                                    + pre(json.dumps({k: persistence[k] for k in ["checkpoint_query_ids_preserved",
                                          "resumed_all_four_queries", "new_input_rows", "pre_restart_files_preserved"]}, indent=2))
                                    + table([{"requête": name, "query_id": cp["metadata"]["id"],
                                              "dernier commit": cp["last_committed_batch"], "state": cp["state_present"]}
                                             for name, cp in persistence["checkpoints"].items()])),
    }
    if args.only and args.only not in views:
        raise ValueError(f"Unknown view: {args.only}")
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        tab = browser.new_page(viewport={"width": 1500, "height": 1000}, device_scale_factor=1)
        for name, (title, sources, body) in views.items():
            if args.only and name != args.only:
                continue
            path = shots / f"{name}.html"
            path.write_text(document(title, sources, body, run_id), encoding="utf-8")
            tab.goto(path.as_uri())
            tab.screenshot(path=str(shots / f"{name}.png"), full_page=True)
        # Actual live master UI, in addition to screenshots of saved command output.
        if not args.only:
            tab.goto("http://localhost:8080", wait_until="networkidle")
            tab.screenshot(path=str(shots / "spark-master-live.png"), full_page=True)
        browser.close()
    hashes = {str(p.relative_to(ROOT)).replace("\\", "/"): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in shots.iterdir() if p.is_file()}
    sources = {str(p.relative_to(ROOT)).replace("\\", "/"): hashlib.sha256(p.read_bytes()).hexdigest()
               for p in out.iterdir() if p.is_file()}
    sources[str(runtime.relative_to(ROOT)).replace("\\", "/")] = hashlib.sha256(runtime.read_bytes()).hexdigest()
    (shots / "manifest.json").write_text(json.dumps({"run_id": run_id, "artifacts": hashes,
                                                    "sources": sources}, indent=2) + "\n", encoding="utf-8")
    print("PHASE4_SCREENSHOTS", shots, "PNG count:", len(list(shots.glob("*.png"))))


if __name__ == "__main__":
    main()

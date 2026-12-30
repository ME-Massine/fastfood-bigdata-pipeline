"""Capture the real, live Spark UI for an isolated Part 3 validation run."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from urllib.request import urlopen

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    args = parser.parse_args()
    source = ROOT / "notebooks/results/part3-scheduler" / args.run_id
    manifest = json.loads((source / "validation.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "READY_FOR_UI_CAPTURE"
    output = ROOT / "docs/screenshots/part3-scheduler" / args.run_id
    output.mkdir(parents=True, exist_ok=True)
    assert not any(output.iterdir()), "Never overwrite an existing capture"
    base = manifest["ui_url"]
    jobs = json.loads((source / "jobs.json").read_text())
    last_job = max(j["jobId"] for j in jobs)
    sql = json.loads((source / "sql.json").read_text())
    assert len(sql) == 1
    sql_id = sql[0]["id"]
    records = []
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 1000, "height": 1000}, device_scale_factor=2)
        for name, route in (
            ("job-stages", f"/jobs/job/?id={last_job}"),
            ("scheduler-stages", "/stages/"),
            ("sql-workload", f"/SQL/execution/?id={sql_id}"),
        ):
            url = base + route
            page.goto(url, wait_until="networkidle")
            page.evaluate("document.fonts.ready")
            page.locator(".spark-logo").count()  # No DOM/CSS changes to the native UI.
            text = page.locator("body").inner_text()
            assert "FastFood-P3-Scheduler-" + args.run_id in page.title()
            if name == "job-stages":
                assert "Stage Id" in text and "Completed Stages" in text
            (output / (name + ".html")).write_text(page.content(), encoding="utf-8")
            (output / (name + ".txt")).write_text(text, encoding="utf-8")
            page.screenshot(path=str(output / (name + ".png")), full_page=True)
            records.append({"name": name, "url": url, "captured_utc": datetime.now(timezone.utc).isoformat()})
        browser.close()
    # Independently record the live REST linkage at the time of capture.
    with urlopen(base + "/api/v1/applications/" + manifest["application_id"] + f"/jobs/{last_job}") as r:
        job = json.load(r)
    (output / "job-api.json").write_text(json.dumps(job, indent=2) + "\n", encoding="utf-8")
    assert job["status"] == "SUCCEEDED" and job["stageIds"]
    result = {"status": "PASS", "run_id": args.run_id,
              "application_id": manifest["application_id"], "native_live_ui": True,
              "dom_or_css_modified": False, "last_job": last_job,
              "last_job_scheduler_stage_ids": job["stageIds"], "sql_execution_id": sql_id,
              "captures": records,
              "files_sha256": {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(output.iterdir())}}
    (output / "manifest.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

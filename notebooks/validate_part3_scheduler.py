"""Capture a new, isolated run of the original Part 3 join/aggregation.

No benchmarks, streaming queries or historical outputs are rerun/overwritten.
Keep the real driver UI alive for browser capture until <output>/STOP exists
or --ui-seconds expires. Run from /workspace/notebooks in the existing driver.
"""
import argparse
import ast
from contextlib import redirect_stdout
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import time
from urllib.request import urlopen
import uuid

from pyspark.sql import functions as F

from common.schemas import ORDER_SCHEMA, RESTAURANT_SCHEMA
from common.spark_session import get_spark


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default=uuid.uuid4().hex)
    parser.add_argument("--ui-seconds", type=int, default=900)
    args = parser.parse_args()
    # A single path segment prevents an accidental escape from validation paths.
    assert args.run_id and all(c in "0123456789abcdef-" for c in args.run_id)
    output = Path("results/part3-scheduler") / args.run_id
    output.mkdir(parents=True, exist_ok=False)
    started = datetime.now(timezone.utc).isoformat()
    original = Path("03_sparksql_dataframes.ipynb")
    notebook = json.loads(original.read_text(encoding="utf-8"))
    command = ["python", "/workspace/producer/producer.py", "--mode", "file",
               "--n", "50000", "--seed", "2026", "--days", "30",
               "--restaurants", "/workspace/data/restaurants.json",
               "--output", str(output / "orders_history.jsonl")]
    generated = subprocess.run(command, check=True, capture_output=True, text=True)
    (output / "generation.txt").write_text(generated.stdout + generated.stderr, encoding="utf-8")
    shutil.copyfile("/workspace/data/restaurants.json", output / "restaurants.json")
    events = output / "events"
    events.mkdir()
    spark = get_spark("FastFood-P3-Scheduler-" + args.run_id, {
        "spark.eventLog.enabled": "true",
        "spark.eventLog.dir": events.resolve().as_uri(),
        "spark.eventLog.compress": "false",
    })
    try:
        sc = spark.sparkContext
        root = "s3a://lake/validation/part3-scheduler/" + args.run_id
        jvm = sc._jvm
        fs = jvm.org.apache.hadoop.fs.Path(root).getFileSystem(sc._jsc.hadoopConfiguration())
        fs.mkdirs(jvm.org.apache.hadoop.fs.Path(root + "/inputs"))
        for name in ("orders_history.jsonl", "restaurants.json"):
            target = jvm.org.apache.hadoop.fs.Path(root + "/inputs/" + name)
            assert not fs.exists(target)
            fs.copyFromLocalFile(False, False,
                                 jvm.org.apache.hadoop.fs.Path((output / name).resolve().as_uri()), target)
        orders = spark.read.schema(ORDER_SCHEMA).json(root + "/inputs/orders_history.jsonl")
        restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(root + "/inputs/restaurants.json")
        namespace = {"orders": orders, "restaurants": restaurants, "F": F}
        assignments = []
        # Execute exact notebook AST assignments, without its other actions or writes.
        for cell_index, names in ((5, {"delivered"}),
                                  (10, {"restaurants_ref", "enriched", "ca_cat_city"})):
            source = "".join(notebook["cells"][cell_index]["source"])
            for node in ast.parse(source).body:
                if isinstance(node, ast.Assign) and any(
                    isinstance(t, ast.Name) and t.id in names for t in node.targets
                ):
                    assignments.append(ast.get_source_segment(source, node))
                    exec(compile(ast.Module(body=[node], type_ignores=[]), str(original), "exec"), namespace)
        assert len(assignments) == 4
        (output / "original-workload.py").write_text("\n\n".join(assignments) + "\n", encoding="utf-8")
        description = "P3 ORIGINAL - delivered dedup + restaurants join + CA city/category"
        sc.setJobGroup("P3-SCHEDULER-" + args.run_id, description)
        frame = namespace["ca_cat_city"]
        rows = [r.asDict() for r in frame.collect()]
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)
        with (output / "explain.txt").open("w", encoding="utf-8") as handle, redirect_stdout(handle):
            frame.explain(True)
        (output / "category-city.json").write_text(json.dumps(rows, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        ui = "http://127.0.0.1:" + sc.uiWebUrl.rsplit(":", 1)[-1]
        api = ui + "/api/v1/applications/" + sc.applicationId
        recorded = {}
        for endpoint in ("jobs", "stages", "sql"):
            with urlopen(api + "/" + endpoint) as response:
                recorded[endpoint] = json.load(response)
            (output / (endpoint + ".json")).write_text(json.dumps(recorded[endpoint], indent=2) + "\n", encoding="utf-8")
        jobs = recorded["jobs"]
        assert jobs and all(j["status"] == "SUCCEEDED" for j in jobs)
        stage_ids = sorted({s for j in jobs for s in j["stageIds"]})
        assert rows and len(rows) == 28 and stage_ids
        assert all(s["status"] in {"COMPLETE", "SKIPPED"} for s in recorded["stages"])
        manifest = {
            "status": "READY_FOR_UI_CAPTURE", "run_id": args.run_id,
            "started_utc": started, "workload_completed_utc": datetime.now(timezone.utc).isoformat(),
            "scenario": "New validation run; historical Jalon 1 input unavailable. Not a historical regression or benchmark.",
            "generator_command": command, "input_events": 50000, "generator_log": generated.stdout,
            "isolated_root": root, "application_id": sc.applicationId, "spark_version": spark.version,
            "master": sc.master, "ui_url": "http://localhost:" + sc.uiWebUrl.rsplit(":", 1)[-1],
            "job_description": description, "job_ids": sorted(j["jobId"] for j in jobs),
            "scheduler_stage_ids": stage_ids, "category_city_groups": len(rows),
            "source_notebook_sha256": hashlib.sha256(original.read_bytes()).hexdigest(),
            "input_sha256": {n: hashlib.sha256((output / n).read_bytes()).hexdigest()
                             for n in ("orders_history.jsonl", "restaurants.json")},
            "streaming_started": False, "historical_outputs_overwritten": False,
        }
        (output / "validation.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(json.dumps(manifest, ensure_ascii=False), flush=True)
        deadline = time.monotonic() + args.ui_seconds
        while not (output / "STOP").exists() and time.monotonic() < deadline:
            time.sleep(1)
    finally:
        spark.stop()
    print("PART3_SCHEDULER_DRIVER_STOPPED", flush=True)


if __name__ == "__main__":
    main()

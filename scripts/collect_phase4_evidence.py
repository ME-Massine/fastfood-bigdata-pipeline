"""Host-side real Docker command transcripts for Phase 4; never remove volumes."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]


def capture(path, commands):
    with path.open("x", encoding="utf-8") as handle:
        for command in commands:
            handle.write("UTC " + datetime.now(timezone.utc).isoformat() + "\n$ "
                         + " ".join(command) + "\n")
            handle.flush()
            run = subprocess.run(command, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT)
            handle.write(f"\nEXIT {run.returncode}\n")
            handle.flush()
            if run.returncode:
                raise RuntimeError(f"Failed command: {command}; see {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--during-pause", action="store_true")
    parser.add_argument("--restart", action="store_true")
    args = parser.parse_args()
    out = args.results.resolve()
    result = json.loads((out / "validation.json").read_text(encoding="utf-8"))
    group = json.loads((out / "observer-commit.json").read_text(encoding="utf-8"))["group"]
    command = ["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
               "--bootstrap-server", "kafka:9092"]
    if args.during_pause:
        capture(out / "consumer-groups-during-pause.txt", [command + ["--group", group, "--describe"]])
        return
    assert result["status"] == "PASS", result
    if args.restart:
        capture(out / "infra-restart.txt", [["docker", "compose", "ps"],
                                           ["docker", "compose", "restart", "kafka", "minio"]])
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            state = subprocess.run(["docker", "compose", "ps", "--format", "json"],
                                   cwd=ROOT, capture_output=True, text=True, check=True)
            services = [json.loads(line) for line in state.stdout.splitlines() if line.strip()]
            if all(any(s["Service"] == name and s.get("Health") == "healthy" for s in services)
                   for name in ("kafka", "minio")):
                with (out / "infra-restart.txt").open("a", encoding="utf-8") as handle:
                    handle.write("\nBoth services healthy at " + datetime.now(timezone.utc).isoformat() + "\n")
                    handle.write(state.stdout)
                print("PHASE4_INFRA_RESTART_HEALTHY")
                return
            time.sleep(1)
        raise TimeoutError("Kafka/MinIO health after restart")
    restart = json.loads((out / "producer-restart.json").read_text(encoding="utf-8"))
    counts = []
    for name, row in zip(("producer-first", "producer-restarted"), restart["runs"]):
        log = (out / f"{name}.txt").read_text(encoding="utf-8")
        attempted = int(re.search(r"Stopped after (\d+) events", log).group(1))
        assert attempted == row["source_events"], (name, attempted, row["source_events"])
        counts.append({"process": name, "reported_publications": attempted,
                       "observed_kafka_records": row["source_events"]})
    with (out / "producer-publication-audit.json").open("x", encoding="utf-8") as handle:
        json.dump({"status": "PASS", "counts": counts}, handle, indent=2)
        handle.write("\n")
    capture(out / "consumer-groups.txt", [command + ["--group", group, "--describe"],
                                           command + ["--all-groups", "--describe"]])
    prefix = result["root"].replace("s3a://lake/", "local/lake/")
    for name, suffix in [("silver", "/silver/orders_clean/"), ("gold", "/gold/kpi_city_10min/"),
                         ("checkpoints", "/checkpoints/")]:
        capture(out / f"{name}-listing.txt", [["docker", "compose", "run", "--rm", "mc",
                                               "ls", "--recursive", prefix + suffix]])
    capture(out / "lake-listing.txt", [["docker", "compose", "run", "--rm", "mc",
                                        "ls", "--recursive", "local/lake/"]])
    print("PHASE4_COMMAND_EVIDENCE_COLLECTED", out)


if __name__ == "__main__":
    main()

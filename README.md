# FastFood.ma — Real-time Big Data pipeline (Spark + Kafka + MinIO)

University project for the **Écosystème Big Data 2** course (EMSI, 5th year).
FastFood.ma is a fictional food delivery platform operating in Casablanca, Rabat, Marrakech and Tanger.
Its orders are processed with Apache Spark (SparkCore, Spark SQL, GraphFrames, and later
Structured Streaming) and stored in a MinIO data lake (bronze / silver / gold).

```
producer.py ──► Kafka (topic orders, 3 partitions) ──► Spark ──► MinIO  lake/{bronze,silver,gold}
```

| Milestone | Content | Status |
|---|---|---|
| Milestone 1 | Part 1 cluster · Part 2 RDD · Part 3 Spark SQL · Part 4 GraphFrames | ✅ this repo |
| Milestone 2 — Part 5 | Structured Streaming, Bronze JSON, console counts, watermark evidence | implemented and runtime validated; see validation report |
| Milestone 2 — Part 6 | Production pipeline, Silver, Gold Delta, recovery demonstration | next contributor |

## Repository layout

```
docker-compose.yml            Kafka (KRaft), Spark master + 2 workers, MinIO, Jupyter
docker/spark/                 Shared image for Spark and Jupyter (Spark 3.5.3, S3A and GraphFrames jars)
producer/producer.py          Order event generator (--mode file | kafka)
producer/generate_restaurants.py   Generates data/restaurants.json (200 restaurants)
data/restaurants.json         Restaurant reference data (JSON Lines)
notebooks/01_cluster_setup.ipynb        Part 1
notebooks/02_rdd_batch.ipynb            Part 2
notebooks/03_sparksql_dataframes.ipynb  Part 3
notebooks/04_graphframes.ipynb          Part 4
notebooks/part5_streaming.py            Part 5: live Kafka / console / Bronze JSON
notebooks/validate_part5.py             Part 5: live integration + deterministic late-event probe
notebooks/common/             SparkSession factory and explicit schemas, shared by all notebooks
notebooks/results/            JSON results/timings written by the notebooks (used for comparisons)
docs/rapport.tex              Report (French, LaTeX): theory answers, results, screenshots
docs/screenshots/             Screenshots included in the report
docs/partie5-structured-streaming.md    Part 5 theory, design and evidence explanation
docs/jalon2-validation.md      Actual validation commands, results and limitations
docs/jalon2-handover.md        Handover: this contribution ends after Phase 2 / Part 5
```

## Prerequisites

- Docker Desktop (or Docker Engine) with Docker Compose v2, and **≥ 8 GB of RAM** allocated to Docker.
- These ports must be free: 8080–8082, 8888, 4040–4041, 7077, 9000, 9001, 9094.

## 1. Start the cluster

```bash
cp .env.example .env            # optional: change the MinIO credentials
docker compose up -d --build    # the first build downloads Spark plus the jars (~5 minutes)
docker compose ps
```

Two one-shot services run at startup:
- `kafka-init` creates the `orders` topic with 3 partitions;
- `minio-init` creates the `lake` bucket.

Check them with `docker compose logs kafka-init minio-init`.

| Interface | URL |
|---|---|
| Spark Master UI (should show 2 alive workers) | http://localhost:8080 |
| JupyterLab (no token) | http://localhost:8888 |
| Spark driver UI (jobs, stages, DAG, SQL), while a notebook runs | http://localhost:4040 |
| MinIO console (`minioadmin` / `minioadmin`) | http://localhost:9001 |

## 2. Generate the data and load it into the bronze layer

```bash
# 50,000 order events (~5% late, ~2% duplicates)
docker compose exec jupyter python /workspace/producer/producer.py --mode file --n 50000 \
    --output /workspace/data/orders_history.jsonl

# copy the history and the restaurant reference data to MinIO
docker compose run --rm mc cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
docker compose run --rm mc cp /data/restaurants.json     local/lake/bronze/reference/restaurants.json
```

`data/restaurants.json` is committed. To regenerate it: `python producer/generate_restaurants.py`
(deterministic, seed 42).

## 3. Run the notebooks (in order)

Open http://localhost:8888 and run `notebooks/01_…` through `04_…`, one at a time.
Each notebook stops its SparkSession at the end, which frees the cores for the next one.
Take the Spark UI screenshots (port 4040) **before** the last cell (`spark.stop()`).

Or run them headless; the outputs are saved inside the notebooks:

```bash
for nb in 01_cluster_setup 02_rdd_batch 03_sparksql_dataframes 04_graphframes; do
  docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace \
      --ExecutePreprocessor.timeout=1800 /workspace/notebooks/$nb.ipynb
done
```

```powershell
# Windows PowerShell
foreach ($nb in "01_cluster_setup","02_rdd_batch","03_sparksql_dataframes","04_graphframes") {
  docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace `
      --ExecutePreprocessor.timeout=1800 /workspace/notebooks/$nb.ipynb
}
```

> **Windows + Git Bash:** Git Bash rewrites container paths such as `/data/...` and `/workspace/...`
> into Windows paths. Run these commands from PowerShell, or prefix them with `MSYS_NO_PATHCONV=1`.

Notebooks 03 and 04 read `notebooks/results/part2.json` (written by 02), and notebook 04 reads the
silver layer written by 03. Run them in order.

## 4. Check the data lake

```bash
docker compose run --rm mc ls --recursive local/lake/
```

After milestone 1 you should see:

```
bronze/history/orders_history.jsonl
bronze/reference/restaurants.json
silver/orders_history/city=<city>/part-*.snappy.parquet
checkpoints/graphframes/...
```

## Kafka producer (milestone 2)

### Jalon 2 infrastructure (phases 0–1)

The shared image includes the Spark 3.5.3 Kafka connector and Delta Lake 3.3.0.
Kafka data and KRaft metadata persist in the `kafka-data` named volume; MinIO
continues to use `minio-data`. Never remove these volumes to restart a query.
Kafka uses its Compose service name `kafka:9092` internally; an unrelated host
container named `kafka` can coexist with this project's broker.

For Parts 5–6, use `common.streaming.get_streaming_spark()` in a fresh kernel.
It enables Delta only for that session. `common.streaming` also supplies lake
paths, distinct named checkpoints, a 10-minute watermark, a 5-second trigger,
and explicit-schema Kafka parsing. The existing Jalon 1 session factory is unchanged.
Only one driver should write a given Delta table on this S3-compatible storage.

Build/start and run the isolated connector smoke probe:

```powershell
docker compose build spark-master
docker compose up -d --no-build
docker compose exec -w /workspace/notebooks jupyter python smoke_phase1.py
# Optional persistence check; retains all named volumes and existing objects:
docker compose up -d --no-deps --force-recreate kafka minio
docker compose exec -w /workspace/notebooks jupyter python smoke_phase1.py --verify results/phase1-smoke.json
```

Wait for Kafka and MinIO to become healthy before the verification command.
The probe retains its unique test topic and `lake/smoke/phase1/<run-id>/` objects,
and records results in `notebooks/results/phase1-smoke.json`. It never populates
or resets the assignment's Bronze/Silver/Gold tables. Part 5 is implemented below;
Part 6 remains for the next contributor.

### Partie 5 — Structured Streaming (Phase 2)

Run in two PowerShell terminals, with the cluster already running and no other
Spark notebook occupying its executors:

```powershell
# Terminal 1: fresh Spark driver; Ctrl+C stops its three queries cleanly
docker compose exec -w /workspace/notebooks jupyter python part5_streaming.py
# Terminal 2: assignment producer at 20 events/s; Ctrl+C to stop
docker compose exec jupyter python /workspace/producer/producer.py --mode kafka --rate 20
```

The three independent queries write raw console output in append mode, JSON Lines
to `s3a://lake/bronze/orders_raw/`, and city/status event counts in console complete
mode. Bronze includes the exact Kafka payload in `raw_json`, its typed fields and
Kafka provenance. No business duplicates or late raw records are removed. Each
query owns a separate persistent checkpoint under `lake/checkpoints/jalon2/part5_*`.
Keep both the Bronze destination and its checkpoint; run only one owner at a time.
The console displays at most 20 raw rows per batch; Bronze persists every row.

For a bounded demonstration, append `--seconds 45` to the first command. To run the
actual integration validation, stop the live driver and all external producers first:

```powershell
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_part5.py
docker compose run --rm mc ls --recursive local/lake/bronze/orders_raw/
docker compose run --rm mc ls --recursive local/lake/checkpoints/jalon2/
```

The validation adds 240 events at 20/s to `orders` with accelerated life cycles
(`--time-scale 1000`) to show several statuses within a short run. It compares Kafka
offsets and exact payloads with Bronze, checks multiple data batches, and runs a
separate timestamp-state probe proving a 15-minute-late rejection after a 10-minute
watermark. The late record remains in raw JSON. It never resets data or checkpoints;
reruns add events and retain a unique probe topic/prefix. Counts accumulate across
runs and include producer duplicates. Saved evidence is under
`notebooks/results/part5/`; capture the combined stdout/stderr to `runtime.txt` when
refreshing evidence. The validator overwrites its local result files on rerun;
archive them first if needed. The probe is not a Part 6 production window.

See [Part 5 report](docs/partie5-structured-streaming.md),
[validation](docs/jalon2-validation.md), and [handover](docs/jalon2-handover.md).
Historical lake data is absent in this Docker context: the original Jalon 1
notebooks, outputs and report are preserved, but full Jalon 1 regression was not run.
Phases 3–5 and Part 6 are outside this contribution.

### Verify the saved Part 5 evidence

From the repository root, with Python and Git available:

```powershell
python -B scripts/verify_part5_evidence.py
python -B -m unittest discover -s tests -p test_verify_part5_evidence.py -v
```

The normal verification reads the saved runtime evidence and checks the 25 protected
Jalon 1 files against the Git revision recorded in `docs/jalon2-baseline.json`.
Text comparisons normalize only CRLF/LF line endings; binary files must match byte
for byte. The baseline Git objects must be available locally, including in a shallow
checkout. This command needs no Docker, existing volumes or running cluster, and
writes nothing by default. It verifies recorded results, not a new pipeline run.

Optional checks are separate:

```powershell
# Current project: resolve actual volume names from Compose config and verify
# com.docker.compose.project / com.docker.compose.volume ownership labels.
python -B scripts/verify_part5_evidence.py --check-project-volumes
# Original development host ONLY: exact legacy SHA-256 and old global inventory.
python -B scripts/verify_part5_evidence.py --audit-original-host
```

Only the first optional check requires this project's Kafka/MinIO volumes. Its
scope is existence and ownership labels, not stored contents or recovery. Other
projects' volumes are ignored. The original-host audit retains the meaning of the
old byte hashes and inventory; it is not required on another machine. The original
`preservation.json` remains a historical snapshot. Add `--output <path.json>` to
explicitly save a new result without replacing that snapshot.

```bash
# from the jupyter container (Kafka address inside the Docker network: kafka:9092)
docker compose exec jupyter python /workspace/producer/producer.py --mode kafka --rate 20
# from the host (pip install confluent-kafka): external listener localhost:9094
python producer/producer.py --mode kafka --rate 20 --bootstrap localhost:9094
```

`--time-scale` (default 10) speeds up the order life cycle (creation → pickup → delivery) for demos.
Lateness (up to 15 minutes) is never sped up.

## Required screenshots (milestone 1)

- [ ] Spark Master UI showing **2 alive workers** (Part 1)
- [ ] MinIO console showing the `lake` bucket (Part 1)
- [ ] DAG and stages in the Spark UI (Parts 2 and 3)
- [ ] Output of `explain(True)` (Part 3)
- [ ] `mc ls --recursive local/lake/`
- [ ] PageRank top 10 and number of connected components (Part 4)

## Building the report

```bash
cd docs
latexmk -pdf rapport.tex      # or run "pdflatex rapport.tex" twice
```

Screenshots are read from `docs/screenshots/`. If a file is missing, the report shows a red
"Capture à ajouter" box in its place, so it always compiles.

## Troubleshooting

- **Fewer than 2 workers / application stuck in `WAITING`**: another notebook still holds the cores.
  Run `spark.stop()` in it, or restart its kernel.
- **`Port 4040 already in use`**: the second SparkSession takes port 4041 (also exposed).
- **Out of memory / container killed**: raise the memory allocated to Docker Desktop
  (Settings → Resources).
- **Driver `OutOfMemoryError` in `connectedComponents()`**: the driver already gets 2 GB
  (`docker/spark/spark-defaults.conf`). If it still fails, restart the notebook kernel and run
  notebook 04 on its own.
- **Stop while preserving data**: `docker compose down` retains the named Kafka
  and MinIO volumes. Do not use the volume-removal option when resuming this work.

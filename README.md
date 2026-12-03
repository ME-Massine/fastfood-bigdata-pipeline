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
| Milestone 2 | Part 5 Structured Streaming · Part 6 Spark-Kafka production pipeline (Delta Lake) | to do |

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
notebooks/common/             SparkSession factory and explicit schemas, shared by all notebooks
notebooks/results/            JSON results/timings written by the notebooks (used for comparisons)
docs/rapport.tex              Report (French, LaTeX): theory answers, results, screenshots
docs/screenshots/             Screenshots included in the report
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
- **Reset everything**: `docker compose down -v` (also deletes the MinIO volume).
  Kafka keeps no volume, so `docker compose down` also empties the `orders` topic.

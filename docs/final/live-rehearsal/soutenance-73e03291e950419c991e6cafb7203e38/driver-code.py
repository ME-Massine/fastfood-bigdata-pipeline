import json, os, time
from pathlib import Path
from common.schemas import RESTAURANT_SCHEMA
from common.streaming import RESTAURANTS, get_streaming_spark
from part5_streaming import stop_queries
from part6_pipeline import restaurant_reference, start_silver, start_kpis

demo_id = os.environ['DEMO_ID']
root = 's3a://lake/demonstrations/soutenance/' + demo_id
spark = get_streaming_spark('FastFood-Soutenance-live')
queries = []
try:
    spark.sparkContext.setLogLevel('WARN')
    spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS).coalesce(1).write.json(root + '/reference')
    ref = restaurant_reference(spark, root + '/reference')
    silver = root + '/silver/orders_clean'
    checkpoint = root + '/checkpoints'
    p = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(silver)
    p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).mkdirs(p)
    queries.append(start_silver(spark, ref, topic=demo_id, path=silver, checkpoint_root=checkpoint))
    ready, kpis_started, kpis_ready, seen = False, False, False, {}
    deadline = time.monotonic() + 900
    while time.monotonic() < deadline and not Path('/tmp/' + demo_id + '.stop').exists():
        for q in queries:
            if q.exception():
                raise RuntimeError(str(q.exception()))
        if not ready and all(q.lastProgress for q in queries):
            print('DEMO_READY ' + demo_id + ' ' + root, flush=True)
            ready = True
        progress = queries[0].lastProgress
        if progress and progress['numInputRows'] > 0 and progress['batchId'] not in seen:
            seen[progress['batchId']] = True
            print('DEMO_PROGRESS ' + json.dumps(progress), flush=True)
            table = spark.read.parquet(silver)
            print('DEMO_SILVER_ROWS ' + str(table.count()), flush=True)
            table.select('order_id', 'status', 'city', 'event_time').show(5, False)
            if not kpis_started:
                # Discover city/date partitions from committed files, not an empty directory.
                queries.extend(start_kpis(spark, silver=silver, gold=root + '/gold/kpi_city_10min',
                                         sliding=root + '/gold/cancellation_city_sliding',
                                         sessions=root + '/gold/courier_sessions', checkpoint_root=checkpoint))
                kpis_started = True
                print('DEMO_KPIS_STARTED', flush=True)
        if kpis_started and not kpis_ready:
            processed = {q.name: next((p for p in reversed(q.recentProgress)
                                      if p['numInputRows'] > 0), None) for q in queries[1:]}
            if all(processed.values()):
                print('DEMO_KPIS_READY ' + json.dumps(processed), flush=True)
                kpis_ready = True
        time.sleep(2)
    for q in queries:
        if q.exception():
            raise RuntimeError(str(q.exception()))
finally:
    stop_queries(queries)
    spark.stop()

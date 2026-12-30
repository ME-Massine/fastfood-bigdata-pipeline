# Soutenance — FastFood.ma, dix minutes

Binôme : Massine AMAKHTARI et Amine MOUSSAID. Support principal :
[rapport final](rapport-final.pdf), sans diaporama supplémentaire. Le sujet demande
une démonstration puis des questions individuelles ; il n'impose pas de slides.
Le déroulé réserve deux minutes aux questions individuelles du jury. La liste
ci-dessous sert à la préparation ; elle n'est pas à lire intégralement pendant le passage.

## Préparation avant le passage

Ouvrir le rapport, le Master (`http://localhost:8080`), Jupyter (`http://localhost:8888`)
et les [captures de reprise](screenshots/phase4/8ae839c066b04ed9a76b13c2f622c680/).
Le cluster peut être démarré avec `docker compose up -d --no-build` ; ne reconstruire
l'image que si elle manque. Vérifier `docker compose ps` et arrêter les autres
sessions Spark. Ne pas supprimer de volume, checkpoint ni preuve.

La **démonstration streaming en direct est obligatoire dans le déroulé normal** :
le driver est prêt avant le passage, puis le producteur publie de nouveaux événements
devant le jury. Topic, sorties et quatre checkpoints sont neufs et isolés sous
`s3a://lake/demonstrations/soutenance/<UUID>/`. Les preuves et tables métier existantes
ne sont pas réutilisées comme destinations. Les captures et lectures batch servent
uniquement de repli annoncé en cas d'indisponibilité ; elles ne remplacent pas une
démonstration live réussie. La reprise de 120 s n'est pas rejouée.

## Déroulé chronométré

| Temps | Intervenant proposé | Message et démonstration |
|---|---|---|
| 0:00–0:35 | Massine | Objectif : quatre villes, événements de statut, CA livré et activité des livreurs. Présenter le rapport et les trois couches du lake. |
| 0:35–1:15 | Massine | Master/driver/executors/SparkContext ; deux workers et quatre cœurs. Montrer Master et `docker compose ps`. |
| 1:15–1:55 | Massine | RDD : 50 000 événements historiques, 15 511 livraisons uniques, CA par ville. Expliquer les deux shuffles et les trois stages de la capture, dont un réutilisé. |
| 1:55–2:40 | Massine | SQL : schéma explicite, jointure broadcast, Catalyst/Tungsten, UDF versus expression native. Les benchmarks viennent des JSON conservés ; pas d'essai Jalon 1 récent. |
| 2:40–3:20 | Amine | Graphe biparti : 3 713 sommets, 10 540 arêtes, quatre composantes ; PageRank mesure une audience, le top RDD un volume. |
| 3:20–4:00 | Amine | Partie 5 : deux micro-batches conservés, 480 événements / 16 groupes ; expliquer le rejet 12:05 avec watermark 12:10 et la conservation JSON. |
| 4:00–6:00 | Amine | **Live obligatoire** : lancer le producteur borné du terminal B ; montrer dans A un nouveau batch Kafka, ses offsets, le compteur Silver et cinq événements nouvellement traités. Montrer les fichiers de ce run avec mc. Expliquer les quatre checkpoints et les trois fenêtres. |
| 6:00–6:45 | Binôme | Preuve de reprise enregistrée, distincte du live : 120,287 s, +2 400 messages ; 4 109 − 70 = 4 039 Silver ; Gold 248 147,81 MAD ; offsets 1369/1355/1385. Fixtures Phase 3 : 230 MAD. |
| 6:45–7:30 | Amine | Décrire le groupe observateur et son lag malgré le rattrapage Spark. Expliquer `offsets/N` planifié versus `commits/N` durable. |
| 7:30–8:00 | Binôme | Persistance, mêmes hashes et quatre checkpoints. Limites : arrêt contrôlé, état non borné, console non exactly-once, historique Jalon 1 absent. |
| 8:00–10:00 | Jury / binôme | Questions individuelles, deux à quatre questions selon leur profondeur. Répondre avec une définition, une preuve et sa limite. |

Chaque membre doit pouvoir expliquer l'ensemble, indépendamment de ce partage proposé.
Éviter de lire les lignes de code une à une ; relier chaque mécanisme à une preuve.

## Terminal A — préparer le cluster et le driver avant le passage

PowerShell à la racine, aucun autre driver Spark actif. Lancer au plus trois
minutes avant le passage et attendre **DEMO_READY** avant de commencer les dix
minutes. Kafka/MinIO doivent être healthy ; le Master doit afficher deux workers.

```powershell
docker compose up -d --no-build
docker compose ps
docker compose run --rm mc stat local/lake/bronze/reference/restaurants.json
# Seulement si absent : copier le référentiel, sans remplacer un objet existant.
# docker compose run --rm mc cp /data/restaurants.json local/lake/bronze/reference/restaurants.json
$demoId = "soutenance-" + [guid]::NewGuid().ToString("N")
Write-Host "DEMO_ID=$demoId"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $demoId --partitions 3 --replication-factor 1
$demoCode = @'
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
'@
$demoCode | docker compose exec -T -e DEMO_ID=$demoId -w /workspace/notebooks jupyter python -u -
```

Ce bloc appelle les **fonctions de production existantes**, avec trigger cinq
secondes et quatre checkpoints dédiés ; il n'ajoute aucune transformation métier.
`DEMO_READY` signifie que l'ingestion Kafka est prête. Les trois lecteurs KPI
sont lancés après le premier commit Silver : Spark découvre ainsi les partitions
`city/date` à partir de vrais fichiers. Les démarrer sur le répertoire vide peut
provoquer des erreurs de disposition de colonnes dans ce scénario Spark 3.5.3.
Attendre aussi `DEMO_KPIS_READY`, qui confirme un batch avec entrées dans chacun
des trois lecteurs, et vérifier l'absence d'exception. Cela ne signifie pas que
des fenêtres Gold sont déjà finalisées.
Le signal consulte `recentProgress` : un batch vide peut déjà avoir remplacé
le dernier batch non vide dans `lastProgress` d'une requête plus rapide.
Le référentiel est figé dans le préfixe neuf. Le driver s'arrête au bout de quinze
minutes ou sur le signal d'arrêt ci-dessous. En cas d'attente prolongée avant le
passage, l'arrêter et préparer un nouvel UUID. Conserver tous les objets créés.

## Terminal B — émission live à 4:00, pendant la soutenance

Saisir l'identifiant affiché dans A, puis lancer ces commandes après DEMO_READY :

```powershell
$demoId = Read-Host "DEMO_ID affiche dans le terminal A"
docker compose exec -T jupyter python -u /workspace/producer/production_producer.py --topic $demoId --rate 20 --n 120
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $demoId --time -1
docker compose run --rm mc ls --recursive "local/lake/demonstrations/soutenance/$demoId/silver/orders_clean/"
```

Résultats à **observer à chaque passage** : publication
de 120 messages en environ six secondes ; nouveaux offsets sur le topic neuf,
puis au moins un `DEMO_PROGRESS` avec `numInputRows > 0`, des `endOffset`, un
`DEMO_SILVER_ROWS > 0` et les IDs/statuts nouvellement traités. Le total des fins
Kafka doit être 120 après flush ; Silver peut être inférieur après déduplication
et rejets intentionnels. Attendre le commit Silver avant le listing si nécessaire.
Montrer également `DEMO_KPIS_READY` avant de conclure au succès des quatre requêtes.
Si ces signaux manquent, annoncer que le live n'est pas confirmé et utiliser le repli.

**Gold n'est pas promis en six secondes.** Les sorties append attendent que le
watermark dépasse la fin des fenêtres/sessions. Il progresse avec le maximum
d'event_time, pas avec une simple attente murale. Expliquer ce point en direct ;
la finalisation démontrée par le marqueur CLOCK reste la preuve distincte de
Phase 4. Ne pas injecter de marqueur ni modifier ses checkpoints pour ce passage.

## Repli uniquement — preuves enregistrées et lecture batch

En cas de panne, annoncer la différence entre le run live et les preuves
enregistrées. Montrer d'abord les captures préparées ; ne lancer la lecture batch
qu'après arrêt du driver live, pour libérer ses executors :

```powershell
# Terminal B : demande l'arrêt ; attendre la fin de A avant tout autre driver.
docker compose exec -T jupyter touch "/tmp/$demoId.stop"
docker compose exec -T -w /workspace/notebooks jupyter python -c "from common.streaming import get_streaming_spark; from part6_pipeline import inspect_gold; s=get_streaming_spark('FastFood-Soutenance-repli'); p='s3a://lake/validation/phase4/8ae839c066b04ed9a76b13c2f622c680'; inspect_gold(s,p+'/gold/kpi_city_10min'); print('SILVER',s.read.parquet(p+'/silver/orders_clean').count()); s.stop()"
```

Repli attendu seulement si les objets Phase 4 sont encore présents : Silver
**4 039**, Gold **6 lignes / 248 147,81 MAD**, historique Delta **0–15**.
Les captures conservent sliding **16** lignes et sessions **64**. Ces valeurs
ne sont jamais attribuées aux 120 nouveaux messages de la démonstration.

La reprise complète n'entre pas confortablement dans une démonstration de dix
minutes avec toutes les parties : la vidéo n'est pas demandée et n'est pas créée.
Le protocole reproductible de cinq à six minutes est documenté dans le README
et les [preuves Phase 4](jalon2-validation.md#phase-4--interruption-réelle-réconciliation-et-persistance).

## Questions probables et réponses courtes

| Question | Éléments de réponse attendus |
|---|---|
| Driver ou Master : qui planifie les tâches ? | Le driver découpe/planifie ; le Master alloue les ressources. Les workers lancent les executors. |
| Pourquoi trois stages RDD ? | Déduplication puis somme par ville créent deux frontières de shuffle ; le premier stage a été réutilisé dans la capture. |
| Pourquoi le natif évite l'UDF ? | Pas de franchissement JVM/Python, expression visible par Catalyst et codegen Tungsten. |
| Dataset en Python ? | Pas d'API d'objets Dataset typés ; DataFrame avec schéma et contrôle à l'analyse. |
| Pourquoi PageRank et nombre de commandes diffèrent ? | Les arêtes sont des couples distincts, non pondérés par nb_orders pour ce PageRank ; l'exclusivité des clients intervient. |
| Un watermark supprime-t-il du Kafka/Bronze ? | Non. Il gouverne l'état de certains opérateurs ; la projection brute garde les messages. |
| Dix minutes de watermark bornent-elles la déduplication ? | Pas avec la clé ID/statut requise, sans timestamp dans la clé ; l'état reste non borné. |
| Pourquoi quatre requêtes ? | Séparer les opérateurs avec état via Silver ; checkpoints et watermarks indépendants, pas de transaction globale. |
| Le taux d'annulation divise-t-il par tous les événements ? | Non : CANCELLED / (CANCELLED + DELIVERED). Sinon un cycle à trois statuts déforme le taux. |
| Une session de 501 s prouve-t-elle 501 s de travail ? | Non : exemple observé 201 s, gap 300 s ; le span inclut l'inactivité. |
| Pourquoi aucun nouveau Gold après une simple attente ? | Le watermark suit le maximum d'event_time ; le dernier groupe reste ouvert sans nouveaux événements. |
| Kafka consumer lag et retard Spark sont-ils identiques ? | Non. L'observateur committe dans Kafka ; Spark reprend via ses propres journaux de checkpoint. |
| Que signifie offsets/13 sans commits/13 ? | Lot planifié mais pas confirmé ; reprise depuis le dernier commit, avec rejeu protégé par le sink. |
| L'exactly-once est-il universel ? | Non : source rejouable, état/checkpoint durables, sink idempotent/transactionnel et identité stable. Console exclue ; crash brutal/corruption non qualifiés. |
| Les 4 109 messages sont-ils tous organiques ? | Non : 3 984 + 120 publications producteur, quatre références et un marqueur futur explicitement enregistrés. |
| Pourquoi ne pas relancer Jalon 1 pour confirmer les chiffres ? | Son historique lake n'est pas disponible ; régénérer un autre jeu ne reproduirait pas l'expérience sauvegardée. |
| Pourquoi les temps du rapport final diffèrent-ils du vieux PDF ? | Le final cite la série JSON conservée ; le PDF individuel garde une autre capture. Aucune moyenne ni nouvelle mesure. |

## Fin du passage

Après les questions, exécuter dans B `docker compose exec -T jupyter touch "/tmp/$demoId.stop"`
et attendre la fin de A ; le producteur borné est déjà terminé. Conserver
volumes, topic, sorties et checkpoints. Formulation de conclusion : « Le scénario testé est
réconcilié et reprend correctement ; les limites de panne et de croissance de
l'état restent explicites. »

## Répétition mesurée — 30 décembre 2026

**PASS après correction des seules instructions de démonstration.** Sur le
cluster déjà healthy, préparation **31,984 s**, dont attente de `DEMO_READY`
30,203 s et vérification initiale des offsets ; puis démonstration complète
**31,031 s / 120 s**, arrêt propre supplémentaire **3,313 s** (sortie 0,
aucune application Spark active après arrêt).

Run `soutenance-73e03291e950419c991e6cafb7203e38` : **120 nouveaux messages**
en 6,312 s ; offsets Kafka `0/0/0 → 45/40/35` (partitions 0/1/2).
Premier `DEMO_PROGRESS` à +8,250 s, 48 entrées ; premier compteur Silver
**48** à +10,641 s et cinq nouveaux IDs à +11,984 s. Il s'agit d'un instantané
du premier batch, pas du total final. `DEMO_KPIS_READY` à +28,875 s : chacun
des trois lecteurs a terminé un batch avec 120 entrées ; listing Parquet
confirmé avant +31,031 s. Aucun Gold finalisé n'est requis sans avancement
supplémentaire du watermark.

Deux tentatives préalables sont conservées : lecteurs KPI initialisés sur
Silver vide (erreurs de colonnes), puis signal cherchant des batches non vides
simultanés dans `lastProgress` (requêtes saines, signal manqué). Les corrections
ci-dessus ont été vérifiées dans le dernier run. Aucun code métier n'est modifié.
Un message RPC `Could not find CoarseGrainedScheduler` est enregistré après le
signal d'arrêt ; aucune requête n'a terminé en erreur dans le run concluant.

[Bilan concis et traces des trois tentatives](final/live-rehearsal/README.md).
Les listings avant/après confirment la conservation de tous les objets
préexistants ; seuls les préfixes de démonstration neufs sont ajoutés. Les
140 artefacts protégés sont identiques. Aucun test de reprise de 120 s rejoué.
Ces mesures utilisent les images et dépendances disponibles ; un démarrage à
froid ou une autre machine peut demander davantage de préparation.

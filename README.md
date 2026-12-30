# FastFood.ma — Spark, Kafka et Data Lake MinIO

Projet en binôme du module **Écosystème Big Data 2**, EMSI, 5e année, 2026–2027.
Massine AMAKHTARI et Amine MOUSSAID. Objectif : analyser les commandes de
Casablanca, Rabat, Marrakech et Tanger, du CA historique aux KPI événementiels
durables et à la reprise sur checkpoint.

**Livrables : [rapport français unique — 10 pages](docs/rapport-final.pdf),
[source éditable HTML/CSS](docs/rapport-final.html),
[guide de soutenance — 10 minutes](docs/soutenance-10-min.md),
[conformité et vérifications](docs/verification-finale.md).**

La soutenance prévoit le streaming **en direct à 4:00–6:00**, avec driver préparé
avant le passage, topic UUID neuf et sorties/checkpoints de démonstration isolés.
Les commandes exactes et signaux de progression sont dans le guide ; les preuves
enregistrées et lectures batch y servent uniquement de repli.

Les six parties sont implémentées ; les phases 0–4 sont validées dans le
périmètre documenté. La Phase 5 consolide les livrables sans nouvelle expérience.
Les rapports [Jalon 1](docs/rapport.pdf) / [LaTeX](docs/rapport.tex) et
[Partie 5](docs/partie5-structured-streaming.pdf) / [Markdown](docs/partie5-structured-streaming.md)
restent intacts avec leurs preuves.

## Architecture et stack

```text
producteur → Kafka orders (3 partitions)
  ├→ Partie 5 : console append + Bronze JSON + comptes ville/statut complete
  └→ Partie 6 : schéma → nettoyage → watermark → déduplication
               + restaurants statiques → Silver Parquet city/date
Silver → 3 lecteurs indépendants → Gold Delta tumbling + sliding/session Parquet
Chaque requête possède son propre checkpoint durable sur MinIO.
```

Le producteur historique `producer.py --mode file|kafka` reste inchangé.
`production_producer.py` ajoute un UUID par lancement Kafka pour éviter les
collisions d'IDs, en conservant les IDs des statuts et doublons d'une commande.
La Partie 6 lit directement Kafka ; son archivage Bronze reste une requête
indépendante de Partie 5.

| Élément | Version / configuration validée |
|---|---|
| Spark / PySpark | 3.5.3, standalone, Master + deux workers de 2 cœurs / 2 Go |
| Scala / Java | 2.12 / 17, image commune driver et executors |
| Kafka | 3.8.1, KRaft, topic orders à trois partitions |
| GraphFrames | 0.8.3 pour Spark 3.5 / Scala 2.12 |
| Delta Lake | 3.3.0, factory Jalon 2 avec extensions Delta |
| MinIO / S3A | bucket lake, Hadoop et hadoop-aws 3.3.4 |
| Interface / code | JupyterLab 4.2.5, Python, confluent-kafka 2.6.0 |

## Prérequis et démarrage

Docker Desktop/Engine et Compose v2 ; **au moins 8 Go de RAM** attribués à
Docker. Ports libres : 8080–8082, 8888, 4040–4041, 7077, 9000, 9001, 9094.
Depuis PowerShell à la racine :

```powershell
# Facultatif, seulement si .env est absent : Copy-Item .env.example .env
docker compose config --quiet
docker compose up -d --no-build
docker compose ps
# Première installation seulement, si l'image manque :
# docker compose build spark-master
# docker compose up -d --no-build
```

`kafka-init` crée orders et `minio-init` crée lake ; contrôler leurs logs en cas
d'erreur. Kafka et MinIO doivent être healthy avant de lancer Spark.

| Interface | Adresse locale |
|---|---|
| Master Spark | http://localhost:8080 |
| JupyterLab | http://localhost:8888 |
| UI du driver actif | http://localhost:4040 (ou 4041) |
| MinIO | http://localhost:9001 ; défaut local minioadmin / minioadmin |

Kafka : `kafka:9092` dans Docker, `localhost:9094` sur l'hôte.
Les identifiants sont ceux du développement local ; MinIO peut être configuré
dans .env. Les volumes `kafka-data` et `minio-data` sont persistants, avec noms
réels dépendants de Compose. **Ne supprimer ni volumes ni checkpoints.**
`docker compose down` conserve les volumes ; source, plan, destination et
checkpoint doivent rester associés pour reprendre.

## Exécuter les six parties

### Parties 1 à 4 — batch et graphes

Ouvrir Jupyter et exécuter les notebooks dans l'ordre, un seul driver à la fois :

| Partie | Notebook | Résultat |
|---|---|---|
| 1 | [01_cluster_setup.ipynb](notebooks/01_cluster_setup.ipynb) | versions, ressources et répartition des tâches |
| 2 | [02_rdd_batch.ipynb](notebooks/02_rdd_batch.ipynb) | CA, panier, top 5, lineage et DAG |
| 3 | [03_sparksql_dataframes.ipynb](notebooks/03_sparksql_dataframes.ipynb) | SQL, schémas, jointure, UDF/native et Silver historique |
| 4 | [04_graphframes.ipynb](notebooks/04_graphframes.ipynb) | degrés, PageRank, composantes, motifs et messages |

**Historique lake Jalon 1 absent localement.** Les notebooks sauvegardés sont
consultables ; leurs résultats ne sont pas une régression récente. Pour les
reproduire, récupérer le jeu d'origine s'il est disponible ou travailler sur
**une copie de travail et un lake dédiés** avec un nouveau jeu. Les cellules
écrivent les JSON de résultats et Silver : ne pas réexécuter sur les preuves
conservées. Un nouveau jeu ne reproduira pas les chiffres historiques.

Dans cet environnement dédié seulement :

```powershell
docker compose exec -T jupyter python /workspace/producer/producer.py --mode file --n 50000 --output /workspace/data/orders_history.jsonl
docker compose run --rm mc cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
docker compose run --rm mc cp /data/restaurants.json local/lake/bronze/reference/restaurants.json
foreach ($nb in "01_cluster_setup","02_rdd_batch","03_sparksql_dataframes","04_graphframes") {
  docker compose exec -T jupyter jupyter nbconvert --to notebook --execute `
    --output-dir /workspace/notebooks/results/reexecution `
    --ExecutePreprocessor.timeout=1800 "/workspace/notebooks/$nb.ipynb"
}
```

Les sources notebook ne sont pas réécrites par cette commande, mais leurs cellules
modifient données/résultats : l'isolation reste nécessaire. Les notebooks 03/04
dépendent des précédents. Pour une capture de DAG, garder le driver actif.

### Partie 5 — Structured Streaming

Dans deux terminaux, avec le cluster sain :

```powershell
# A : trois requêtes ; checkpoints part5_* existants
docker compose exec -T -w /workspace/notebooks jupyter python -u part5_streaming.py
# B : commande historique du sujet, comportement inchangé
docker compose exec -T jupyter python /workspace/producer/producer.py --mode kafka --rate 20
```

Ctrl+C arrête proprement ; `--seconds 45` borne le premier script.
Bronze `s3a://lake/bronze/orders_raw/` conserve le payload exact dans
`raw_json`, les colonnes typées et la provenance Kafka. Pour rejouer Bronze,
parser **raw_json** avec le schéma : le document externe n'est pas le payload seul.
Le watermark ne filtre pas le brut et ne purge pas les comptes complete.

La validation Partie 5 est déjà sauvegardée ; ne pas relancer son validateur
sur ses fichiers de preuve, qu'il réécrit. Les nouvelles publications s'accumulent
dans Kafka/Bronze. Le producteur UUID de Partie 6 peut aussi alimenter l'archivage.

### Partie 6 — production

Le référentiel doit exister et rester stable pendant une reprise :

```powershell
docker compose run --rm mc stat local/lake/bronze/reference/restaurants.json
# Seulement si absent, sans remplacer un objet existant :
# docker compose run --rm mc cp /data/restaurants.json local/lake/bronze/reference/restaurants.json
# A : un seul propriétaire des quatre checkpoints Partie 6
docker compose exec -T -w /workspace/notebooks jupyter python -u part6_pipeline.py
# B : UUID neuf à chaque lancement
docker compose exec -T jupyter python -u /workspace/producer/production_producer.py --rate 20
```

Les quatre requêtes append ont un trigger de cinq secondes :

| Sortie sous s3a://lake/ | Format et métrique | Checkpoint sous checkpoints/jalon2/ |
|---|---|---|
| silver/orders_clean/ | Parquet city/date, nettoyé et enrichi | part6_silver/ |
| gold/kpi_city_10min/ | Delta, tumbling 10 min : CREATED, CA des DELIVERED | part6_tumbling_gold/ |
| gold/cancellation_city_sliding/ | Parquet, 10 min / pas 5 min : annulations parmi terminaux | part6_sliding/ |
| gold/courier_sessions/ | Parquet, gap 5 min : durée observée distincte des 300 s | part6_sessions/ |

Chaque lecteur Silver réapplique schéma et watermark dix minutes. Append attend
la finalisation événementielle : l'attente murale seule ne clôt pas le dernier groupe.

```powershell
# Table métier uniquement si elle a déjà été créée :
docker compose exec -T -w /workspace/notebooks jupyter python part6_pipeline.py --inspect-gold
docker compose run --rm mc ls --recursive local/lake/
# Nouveau test ciblé facultatif : dossier/topic UUID neufs, aucun autre driver
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_part6.py
```

Les preuves de qualification sont sur des chemins **isolés**, distincts des
tables métier ; leur consultation est décrite dans le
[guide de soutenance](docs/soutenance-10-min.md).

### Reprise complète — optionnelle, déjà validée

Environ cinq à six minutes, dont **120 secondes réelles** sans ingestion.
Elle crée des objets isolés et les conserve. Ne pas relancer pour consulter
le rapport. Pour un nouveau scénario, sans autre driver actif :

```powershell
$recoveryName = "phase4-" + [guid]::NewGuid().ToString("N")
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_phase4.py --output "results/phase4/$recoveryName"
# Après terminaison du driver ; volumes conservés
python scripts/collect_phase4_evidence.py "notebooks/results/phase4/$recoveryName" --restart
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_phase4.py --verify "results/phase4/$recoveryName"
python scripts/collect_phase4_evidence.py "notebooks/results/phase4/$recoveryName"
```

Le script lance le producteur, arrête Silver, mesure la pause monotone, reprend
le même checkpoint et réconcilie Kafka/Silver/fenêtres. Référentiel figé, quatre
événements de référence et un marqueur futur sont explicites ; ils ne prouvent
pas trente minutes de trafic réel. Deux processus de même seed ont des UUID
différents. Le mode --verify reprend les quatre checkpoints dans un driver neuf.

Le protocole de capture stdout/stderr et screenshots est dans
[la validation Phase 4](docs/jalon2-validation.md#phase-4--interruption-réelle-réconciliation-et-persistance).
Choisir de nouveaux noms de journaux/dossiers ; une autre exécution peut produire
des comptes différents. Commande du sujet sur l'observateur du run conservé :

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group phase4-observer-8ae839c066b04ed9a76b13c2f622c680 --describe
```

Cet **observateur séparé** reste committé à 394/368/404. Ce ne sont pas les
offsets gérés par les checkpoints Spark ; son lag ne mesure pas celui de Spark.

## Résultats et preuves

| Scénario distinct | Résultat sauvegardé | Preuves |
|---|---|---|
| Jalon 1 historique | 50 000 événements, 15 511 livraisons uniques ; graphe 3 713/10 540 | [Partie 2](notebooks/results/part2.json), [Partie 3](notebooks/results/part3.json), [Partie 4](notebooks/results/part4.json) |
| Partie 5 / Phase 2 | 480 cumulés réconciliés, 16 groupes ; un rejet de l'état, conservé en brut | [validation](notebooks/results/part5/validation.json), [runtime](notebooks/results/part5/runtime.txt) |
| Partie 6 / Phase 3 | Silver initial 11, final 13 ; Gold 3 / 230 MAD, sliding 7, sessions 3 | [fixtures](notebooks/results/part6/attempt1/validation.json) |
| Partie 6 / Phase 4 | 120,287 s, +2 400 messages ; 4 109 − 70 = 4 039 Silver ; Gold 6 / 248 147,81 MAD ; sliding 16, sessions 64 | [bilan](notebooks/results/phase4/recovery-a/phase4-summary.json), [persistance](notebooks/results/phase4/recovery-a/persistence.json) |

Offsets finaux Kafka et Spark : **1369/1355/1385**. Après restart Kafka/MinIO,
mêmes hashes des quatre tables, quatre checkpoints repris et zéro nouvelle entrée.
Les fixtures Phase 3 ne sont pas additionnées aux messages Phase 4.

[Captures Jalon 1](docs/screenshots/) · [Partie 5](docs/screenshots/part5/) ·
[Phase 4](docs/screenshots/phase4/8ae839c066b04ed9a76b13c2f622c680/) ·
[validation détaillée](docs/jalon2-validation.md) ·
[conception Partie 6](docs/partie6-production-pipeline.md) ·
[passation](docs/jalon2-handover.md).

Contrôles légers, sans Spark :

```powershell
python -B scripts/verify_part5_evidence.py
python -B -m unittest discover -s tests -v
python scripts/verify_final_deliverables.py
git diff --check
```

Le vérificateur contrôle 25 fichiers protégés contre la baseline Git (CRLF/LF
normalisé pour le texte) et les preuves Partie 5. --check-project-volumes ajoute
existence/labels des volumes Compose, pas une reprise. --audit-original-host
reste un audit facultatif de la machine d'origine, pas un prérequis portable.

Le contrôle final couvre **140 entrées** : 64 contre les blobs de `ce22c36`,
76 ajouts Phase 3–4 contre la référence figée `docs/final/preservation-reference.json`.
Seul CRLF/LF est normalisé pour le texte UTF-8 ; PDF et images restent comparés
octet par octet. Le manifeste original `preserved-inputs.json` est conservé.

## Limites et dépannage

- Historique lake Jalon 1 absent : conservation des résultats, pas de régression complète.
- Reprise sur interruption contrôlée avec batch annulé, pas crash brutal/corruption/perte de volume.
- La déduplication requise ID/statut ne purge pas ses clés par watermark : **état non borné**.
- Kafka doit garder les segments rejouables ; conserver ensemble checkpoints, référentiel et sorties.
- Exactly-once propre au sink : journaux fichiers et transactions Delta ; console non durable, aucune transaction globale entre tables.
- Un seul driver écrivain par table Delta sur MinIO ; multi-driver, panne réseau durable et charge longue non qualifiés.
- Certains temps de l'ancien PDF Jalon 1 diffèrent des JSON : le final cite explicitement la série JSON conservée, sans nouvelle mesure.

Application WAITING : arrêter les autres sessions Spark/kernels. UI 4040
occupée : vérifier 4041. Conserver logs/checkpoints face à une erreur ; ne pas
réinitialiser les données pour obtenir un PASS.

## Construire le rapport final

Sur l'hôte : Python, Microsoft Edge, playwright et pypdf (déjà utilisés pour les
captures). Si nécessaire : `python -m pip install playwright pypdf`.

```powershell
python scripts/build_final_report.py --previews
```

Source : docs/rapport-final.html ; PDF : docs/rapport-final.pdf ; contrôles et
aperçus sous docs/final/. Le script vérifie images, liens, faits liés aux preuves,
débordements et **10 pages couverture comprise**, sans lancer Spark.
Voir [la vérification finale](docs/verification-finale.md) pour les résultats effectifs.

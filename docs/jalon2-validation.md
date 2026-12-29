# Jalon 2 — phases 0, 1 et 2 (2026-12-29)

**Phase 2 / Partie 5 terminée et validée** : voir la dernière section. Les
sections des phases 0–1 ci-dessous conservent leur état historique avant la phase 2.

## Preserved baseline

Branch: `feature/jalon-2-streaming-pipeline`, baseline commit `f9bf562`.
`jalon2-baseline.json` records SHA-256 hashes and the initial volume inventory.
All 23 original files under notebooks, data and docs match their baseline hashes;
all 18 pre-existing Docker volumes remain present. No volumes or data were deleted.

This Docker context initially had no FastFood containers or named MinIO volume.
The checkout contained `data/restaurants.json`, but no generated history file.
Consequently the new lake starts empty apart from the retained smoke objects.
Historical notebook outputs remain preserved; old lake contents were not available
in this context and were not reconstructed. An unrelated stopped container named
`kafka` was left untouched; Compose now names the project's broker automatically.

## Infrastructure and dependencies

- Docker Desktop engine available; Compose configuration valid.
- Shared image built successfully: Spark 3.5.3 / Scala 2.12 / Java 17.
- Runtime Hadoop 3.3.4 matches hadoop-aws 3.3.4 and AWS SDK bundle 1.12.262.
- Spark Kafka connector and token provider 3.5.3, Kafka client 3.4.1,
  commons-pool2 2.11.1; other required libraries are provided by Spark.
- Delta JVM and Python libraries pinned to 3.3.0. Python installation uses
  `--no-deps` to preserve the image's bundled PySpark.
- Kafka 3.8.1 stores logs and KRaft metadata in `kafka-data`; a fixed cluster ID
  supports container recreation. MinIO retains its existing `minio-data` mapping.
- Kafka/MinIO healthy; both initialization services exited successfully;
  `orders` has three partitions; master, two workers and Jupyter are running.
- Jalon 2 Delta configuration is opt-in through `common.streaming`; the original
  session factory and Jalon 1 notebooks are unchanged.

## Validation

Commands (PowerShell, repository root):

```powershell
docker compose config --quiet
docker compose build spark-master
docker compose up -d --no-build
docker compose exec -w /workspace/notebooks jupyter python smoke_phase1.py
docker compose up -d --no-deps --force-recreate --wait --wait-timeout 120 kafka minio
docker compose exec -w /workspace/notebooks jupyter python smoke_phase1.py --verify results/phase1-smoke.json
git diff --check
```

The smoke test asserts the original session's batch execution and GraphFrames
inDegrees; tasks on both workers; typed Kafka reads; MinIO Parquet write/read;
Kafka-to-Delta streaming; checkpoint reuse (6 then 9 rows); nine unique Kafka
offset identities; SQL `DESCRIBE HISTORY` and Python DeltaTable history; and
checkpoint offset files on MinIO. The verification run checks the retained nine
Kafka records, ten Parquet rows and nine Delta rows after container recreation.
Results and unique retained topic/object locations are recorded in
`notebooks/results/phase1-smoke.json`; `container_recreation_verified` records the
final persistence verdict. Test data lives only under `lake/smoke/phase1/` and a
uniquely named smoke topic. No assignment datasets are overwritten.

Final outcome: both smoke commands passed (exit 0), including verification after
Kafka and MinIO container recreation; `container_recreation_verified` is `true`.

## Boundaries and next step

Infrastructure is ready for Part 5. Parts 5–6
notebooks and the two-minute production recovery demonstration are not implemented
in these phases. Full historical Jalon 1 computations were not rerun: only the
original batch factory and GraphFrames received runtime smoke checks. Reload the
reference/history through the existing README when those datasets are needed;
do not regenerate history merely to reproduce saved timing/results.

Use a fresh Spark session for Jalon 2, distinct stable checkpoints per query, and
one active driver writing each Delta table on S3-compatible storage. Keep Kafka
retention and the persisted checkpoint together. No commit, push or PR was made.

## Phase 2 — Partie 5 : validation effective

Branche : `feature/jalon2-part5-structured-streaming`, HEAD `f9bf562`.
Run réussi **97191e604f2848b5804eab8ca17bf38d**, le 29 décembre 2026,
**22:22:36–22:23:44 UTC**, Spark 3.5.3, Kafka 3.8.1, MinIO existant,
master standalone et deux workers.

### Commandes exécutées

```powershell
docker compose config --quiet
python -m py_compile notebooks/part5_streaming.py notebooks/validate_part5.py
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_part5.py
docker compose exec -T -w /workspace/notebooks jupyter python part5_streaming.py --seconds 8
docker compose run --rm mc ls --recursive local/lake/bronze/orders_raw/
docker compose run --rm mc ls --recursive local/lake/checkpoints/jalon2/
python scripts/verify_part5_evidence.py
python scripts/capture_part5_evidence.py
git diff --check
```

Le stdout/stderr combiné du validateur est dans `notebooks/results/part5/runtime.txt`.
Pour reproduire sa capture depuis PowerShell, après archivage des preuves précédentes :

```powershell
python -c "import subprocess,pathlib; p=pathlib.Path('notebooks/results/part5/runtime.txt'); f=p.open('w',encoding='utf-8'); r=subprocess.run(['docker','compose','exec','-T','-w','/workspace/notebooks','jupyter','python','-u','validate_part5.py'],stdout=f,stderr=subprocess.STDOUT); f.close(); raise SystemExit(r.returncode)"
```

Arrêter les autres drivers et producteurs avant le validateur ; il lance lui-même
le producteur. Les captures seules demandent Python hôte, `playwright==1.66.1`
et Microsoft Edge. Le rendu Markdown utilise `mistune` déjà dans Jupyter ; aucune
dépendance de capture n'a été ajoutée à l'image Spark.

### Matrice exigence / résultat

| Sujet §3.5.2 | Résultat effectif |
|---|---|
| 1. Lecture Kafka | topic `orders`, trois partitions, métriques des offsets dans `live-progress.json` |
| 2. Schéma et `from_json` | `ORDER_SCHEMA` Partie 3 réutilisé ; aucun event_time/order_id nul sur les 480 lignes de ce jeu valide |
| 3. Console append | sink natif `part5_raw_console`, batches avec données **4 et 5** |
| 4. Bronze JSON parallèle | **480 lignes**, égalité multiensemble exacte `(topic, partition, offset, payload)` avec Kafka ; checkpoint dédié |
| 5. Compteurs complete | **16 groupes**, quatre villes / quatre statuts ; dernière table console native égale au batch Bronze, somme **480** |
| 6. Watermark et retard | watermark **12:10**, événement **12:05** rejeté de l'état ; `numRowsDroppedByWatermark` cumulé **0 → 1**, payload conservé en JSON brut |
| 7. Théorie | `partie5-structured-streaming.md`, HTML et annexe PDF de **7 pages** |
| Captures | tables console successives, console append, mesure watermark et listing réel MinIO |

Les trois requêtes ont chacune deux batches avec données dans le run réussi.
Ce run ajoute **240 événements à 20/s**, `--time-scale 1000` pour montrer plusieurs
statuts en douze secondes. Les **240** événements du premier essai sont conservés :
**480 est le cumul**, pas la taille d'un seul envoi. Les valeurs de la dernière
console sont comparées au batch par `scripts/verify_part5_evidence.py`.

Premier essai : trois sinks validés, puis échec de création du topic de sonde,
car l'instance temporaire `AdminClient` était libérée avant confirmation. Le
validateur garde maintenant sa référence jusqu'à la fin. L'échec est conservé
dans `attempt1-runtime.txt` et `attempt1-validation.json`. Le run suivant est
**PASS, sortie 0**, sans remise à zéro. Le lancement borné `--seconds 8` termine
aussi avec **sortie 0** ; ses métriques sont dans `session-progress.json`.

La sonde utilise `part5-watermark-97191e604f2848b5804eab8ca17bf38d` et
`s3a://lake/validation/part5/97191e604f2848b5804eab8ca17bf38d/`.
Cinq livraisons Kafka confirmées, partition 0 / offsets **0–4**. Les résultats
finalisés sont **12:00, 12:15, 12:20** ; **12:05** est absent, **12:40** encore
dans l'état. Les cinq événements restent dans le JSON brut. Le groupement par
timestamp exact avec sink mémoire est une sonde pédagogique, sans fenêtre ou
dédoublonnage de production Partie 6.

### Preuves enregistrées

- [`validation.json`](../notebooks/results/part5/validation.json), verdict et chemins.
- [`runtime.txt`](../notebooks/results/part5/runtime.txt), sorties natives des consoles et étapes.
- `live-progress.json`, `watermark-progress.json`, métriques Spark complètes.
- `watermark-inputs.json`, `watermark-stages.json`, livraisons et états observés.
- `producer.txt`, sortie du producteur ; commande effective dans `validation.json`.
- `minio-listing.txt`, sorties réelles des deux commandes `mc`.
- `preservation.json`, comptes console/batch, SHA-256 et volumes.
- [`console-complete.png`](screenshots/part5/console-complete.png),
  [`console-append.png`](screenshots/part5/console-append.png),
  [`watermark.png`](screenshots/part5/watermark.png),
  [`bronze-listing.png`](screenshots/part5/bronze-listing.png).

Les captures montrent des pages HTML locales affichant les logs enregistrés,
pas un terminal en direct. Les HTML correspondants sont conservés. Le générateur
lit les preuves réelles ; aucun nombre n'est reconstruit manuellement.

### Préservation et limites

Les **25 fichiers initiaux** sous `notebooks/`, `data/`, `docs/` et `producer/`
ont les mêmes SHA-256 que la baseline : notebooks 01–04, schémas, factory,
résultats, captures, rapport Jalon 1 et producteur préservés. Les **18 volumes
initiaux** et les deux volumes projet Kafka/MinIO restent présents. Aucune
suppression de volume, topic ou donnée.

L'historique Jalon 1 et ses couches historiques sont absents de ce contexte
MinIO. **La régression complète Jalon 1 n'a pas été exécutée** ; les anciens
résultats sont conservés, pas recalculés. Les smoke checks de phase 1 ne la remplacent pas.

Aucune garantie exactly-once de production, reprise officielle de deux minutes,
panne réelle, haute disponibilité ou charge longue durée qualifiée ici. La
console n'est pas transactionnelle ; le sink mémoire de sonde n'est pas durable.
Un watermark seul ne filtre pas le brut et ne purge pas le mode complete.
Le producteur court accélère les statuts ; ce n'est pas un benchmark de sa
distribution de retards/doublons. Les données de démonstration sont cumulatives.

La contribution s'arrête après la phase 2. Partie 6, phases 3–5, Silver/Gold,
reprise et rapport final consolidé reviennent au prochain contributeur :
[`jalon2-handover.md`](jalon2-handover.md). Aucun commit, push, merge ou PR.

## Corrections P2 — vérification portable et audit de la machine d'origine

Les deux constats de la revue finale sont corrigés dans
`scripts/verify_part5_evidence.py`. Le pipeline Partie 5 n'a pas été relancé :
les preuves du run **97191e604f2848b5804eab8ca17bf38d** sont réutilisées.

### Modes et garanties

- **Commande standard, portable** : contrôle les preuves sauvegardées et les
  25 fichiers protégés contre les blobs de la révision Git de la baseline.
  Aucun appel Docker, aucune exigence de volume ou de cluster actif. Les textes
  sont comparés en normalisant seulement CRLF vers LF ; les autres changements
  sont détectés. Les binaires, dont PDF et PNG, sont comparés octet par octet.
  Le résultat indique les IDs des blobs et le mode de comparaison de chaque fichier.
- **`--check-project-volumes`** : ajoute un contrôle en lecture seule des volumes
  réellement montés par les services. Projet, noms logiques et noms réels viennent
  de `docker compose config --format json` ; les labels
  `com.docker.compose.project` / `com.docker.compose.volume` doivent correspondre.
  Les volumes étrangers sont ignorés. Un volume requis absent n'échoue que dans
  ce mode, jamais dans la vérification standard.
- **`--audit-original-host`** : contrôle séparément les anciens SHA-256 exacts
  et l'inventaire global des 18 volumes de la machine d'origine. Ce mode facultatif
  conserve la signification des preuves initiales ; ce n'est pas un prérequis
  d'installation pour le prochain contributeur.

Par défaut, le vérificateur écrit seulement sur stdout. `--output <chemin.json>`
enregistre un résultat explicitement demandé. `jalon2-baseline.json`, l'ancien
`preservation.json`, les logs runtime, métriques, captures et résultats de phase 1
restent inchangés. Les nouveaux résultats n'affirment pas de contrôle Docker
quand celui-ci n'a pas été demandé (`NOT_REQUESTED`).

### Commandes exécutées et résultats

```powershell
python -B -m unittest discover -s tests -p test_verify_part5_evidence.py -v
python -B scripts/verify_part5_evidence.py --output notebooks/results/part5/portable-verification.json
python -B scripts/verify_part5_evidence.py --check-project-volumes --output notebooks/results/part5/project-volume-verification.json
python -B scripts/verify_part5_evidence.py --audit-original-host --output notebooks/results/part5/original-host-audit.json
git diff --check
```

Les **12 tests ciblés passent**, sortie **0**, durée observée **3,984 s**.
Ils utilisent des arborescences Git temporaires, sans créer de commits ni lancer
Spark. Le transcript effectif est dans
[`p2-regression-tests.txt`](../notebooks/results/part5/p2-regression-tests.txt).
Ils couvrent : installation avec les seuls volumes du projet et noms personnalisés ;
absence de Docker dans la commande portable ; checkouts LF/CRLF inchangés ;
modification réelle d'un texte ; modification binaire, y compris PDF ASCII sans
octet nul ; fichier protégé absent ; volume requis manquant ou inventaire vide ;
label de propriété incorrect ; séparation des exigences propres à la machine
d'origine. L'absence de modification des fichiers par la commande standard est
également vérifiée.

Les trois commandes de vérification terminent avec **sortie 0 / PASS** :

| Résultat sauvegardé | Observation vérifiée |
|---|---|
| [`portable-verification.json`](../notebooks/results/part5/portable-verification.json) | 25 fichiers conformes à Git ; comptes console sauvegardés identiques au batch, total 480 ; aucun contrôle Docker demandé |
| [`project-volume-verification.json`](../notebooks/results/part5/project-volume-verification.json) | deux volumes requis présents avec les labels attendus pour le projet Compose courant |
| [`original-host-audit.json`](../notebooks/results/part5/original-host-audit.json) | 25 hashes exacts d'origine conservés et 18 volumes de l'inventaire initial toujours présents sur cette machine |

### Limites de cette qualification

Les variantes LF/CRLF et la machine sans volumes étrangers sont reproduites par
les tests temporaires et des réponses Docker simulées. Aucune nouvelle installation
physique Windows/Linux ni suppression de volumes n'a été effectuée. Le contrôle
Compose réel confirme seulement l'existence et les labels, pas les données du lake,
une panne ou une reprise. Les volumes externes à Compose nécessiteraient une
politique de propriété distincte ; le fichier Compose actuel n'en déclare aucun.
Git et les objets de la révision baseline doivent être disponibles dans le clone.
La régression historique Jalon 1 reste **non exécutée, données absentes**.
Phases 3–5 et Partie 6 restent hors périmètre.

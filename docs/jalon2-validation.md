# Jalon 2 — validation des phases 0 à 5

**État actuel : Phase 5 terminée**, rapport consolidé de dix pages et guide de
soutenance disponibles. Voir [la vérification finale](verification-finale.md).
Les résultats Phase 4 restent ceux du run conservé ; aucun runtime n'est relancé
pour cette consolidation. Les mentions « à faire » des anciennes sections
décrivent leur état historique ; la section Phase 5 clôt la passation.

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

## Phase 3 — Partie 6 : résultats effectifs

Base Git `ce22c36`, branche `feature/jalon2-part6-production-pipeline`.
Run **b81e61c7f130489fb4ed32140de983cd**, **PASS, sortie 0**, le 30 décembre 2026,
de **00:21:56 à 00:23:26 UTC**, Spark **3.5.3**, master standalone et deux workers
observés : `spark-worker-1`, `spark-worker-2`. Le cluster et les volumes existants
sont réutilisés, aucune image reconstruite ni donnée supprimée.

### Commandes réellement exécutées

```powershell
docker compose config --quiet
docker compose ps
docker compose run --rm mc stat local/lake/bronze/reference/restaurants.json
# Objet absent au contrôle précédent ; copie sans remplacement d'un objet existant :
docker compose run --rm mc cp /data/restaurants.json local/lake/bronze/reference/restaurants.json
python -B scripts/verify_part5_evidence.py --check-project-volumes --output notebooks/results/part6/preservation-before.json
python -B -m unittest discover -s tests -v
python -m py_compile notebooks/part6_pipeline.py notebooks/validate_part6.py producer/production_producer.py
```

Commande de capture runtime (PowerShell, fichier créé exclusivement) :

```powershell
python -X utf8 -c "import subprocess,pathlib; p=pathlib.Path('notebooks/results/part6/runtime-attempt1.txt'); f=p.open('x',encoding='utf8'); r=subprocess.run(['docker','compose','exec','-T','-w','/workspace/notebooks','jupyter','python','-u','validate_part6.py','--output','results/part6/attempt1'],stdout=f,stderr=subprocess.STDOUT); f.close(); print('RUNTIME_EXIT',r.returncode); raise SystemExit(r.returncode)"
```

Pour un nouveau run, choisir d'autres noms de journal et de dossier, ou omettre
`--output` (dossier UUID automatique). Le validateur refuse de remplacer un
dossier existant. Le premier run a réussi ; aucun essai défaillant masqué.

### Matrice des exigences et preuves

Les résultats ci-dessous viennent des assertions runtime, pas d'une simulation
des sinks. Preuves : [`runtime-attempt1.txt`](../notebooks/results/part6/runtime-attempt1.txt),
[`validation.json`](../notebooks/results/part6/attempt1/validation.json),
[`progress.json`](../notebooks/results/part6/attempt1/progress.json).

| Exigence §3.6.2 / décision approuvée | Résultat réel |
|---|---|
| Kafka, schéma explicite, watermark 10 min | 21 envois initiaux confirmés ; watermark 12:03 puis 12:30, offsets/progrès sauvegardés |
| Nettoyage puis déduplication ID/statut | 8 événements invalides exclus et 2 doublons supprimés, 11 événements uniques conservés |
| Jointure statique | 10 références reconnues ; 1 inconnue conservée avec `unmatched`, nom/catégorie enrichis contrôlés |
| `distance_band` | 1,9 → court ; 2 → moyen ; 5 → moyen ; 5,1 → long |
| Silver Parquet ville/date | 11 lignes initiales, fichiers sous les deux villes et `date=2026-12-30` ; provenance unique conservée |
| Tumbling 10 min / Gold Delta | 3 lignes finalisées ; comptes CREATED 3/2/1 ; CA livré 100/80/50 MAD, total **230 MAD** |
| Sliding 10 min / pas 5 min | **7 lignes** comparées intégralement aux valeurs attendues ; ratios 0, 0,5 et 1 ; CREATED/PICKED_UP exclus du dénominateur |
| Sessions avec gap 5 min | **3 sessions**, une scission du même livreur après 6 min d'inactivité ; durées observées **360, 60, 360 s**, spans **660, 360, 660 s** |
| Lecture batch et historique Delta | 3 lignes relues ; `DESCRIBE HISTORY` réel, versions **0–3**, opérations `STREAMING UPDATE` |
| Événement tardif / dans le watermark | 12:25 rejeté après maximum 12:40 (15 min de retard) ; 12:35 accepté ; Silver final **13 lignes** |
| Limite de l'API de déduplication | état **11 → 12 → 13 clés**, **0 clé évincée** ; nouvelle occurrence A/DELIVERED à 12:36 toujours supprimée |
| Étapes distinctes et checkpoints | quatre dossiers distincts, chacun avec `offsets`, `commits`, `state` effectivement présents sur MinIO |
| Collisions producteur entre lancements | 3 tests Python : UUID distincts, mêmes IDs pour statuts/doublons injectés, RNG et payloads historiques identiques hors préfixe |

Tables Gold observées après finalisation :

| Ville | Fenêtre UTC | Commandes créées | Événements | Livraisons | CA MAD |
|---|---|---:|---:|---:|---:|
| Casablanca | 12:00–12:10 | 3 | 5 | 1 | 100,00 |
| Rabat | 12:00–12:10 | 2 | 4 | 1 | 80,00 |
| Casablanca | 12:10–12:20 | 1 | 2 | 1 | 50,00 |

Autres preuves dans `notebooks/results/part6/attempt1/` :
`inputs.json`, `silver-initial.json`, `silver-files.json`, `gold-batch.json`,
`sliding-batch.json`, `sessions-batch.json`, `delta-history.json`.
Le topic est `part6-b81e61c7f130489fb4ed32140de983cd`, le préfixe est
`s3a://lake/validation/part6/b81e61c7f130489fb4ed32140de983cd/`.
Ces objets et les quatre checkpoints sont conservés. Le référentiel de test
contient deux restaurants fixes, écrit lui aussi sous ce préfixe unique.

### Préservation, limites et préparation de la Phase 4

**15 tests Python passent**, dont les 12 tests du vérificateur Partie 5 et les
3 tests du nouveau producteur (5,897 s lors de la première exécution). Compilation
Python et `git diff --check` passent. Le vérificateur confirme les **25 fichiers
protégés inchangés**, les preuves Partie 5 avec leur total historique de **480**,
et les deux volumes du projet présents avec les bons labels. Il vérifie les
preuves sauvegardées ; aucune nouvelle exécution live Partie 5 n'est revendiquée.
Les sources du producteur historique, notebooks Jalon 1, résultats, PDF et preuves
Partie 5 ne sont pas modifiés. L'infrastructure Compose et son image sont inchangées.

Les tests utilisent `availableNow`, des arrivées fixées et des checkpoints
réutilisés entre injections courtes. Les tables test ne sont pas les tables
métier par défaut : la lecture batch/historique est qualifiée sur la destination
isolée de la même fonction d'écriture Delta. Aucun peuplement artificiel des
chemins métier n'est nécessaire pour cette qualification.

Le code définit un ratio nul SQL sans événement terminal ; les sept fenêtres du
jeu initial ont toutes un dénominateur positif. La continuité de service,
l'exactly-once après panne, la rétention longue de l'état, la perte réseau et la
concurrence de drivers ne sont pas qualifiées par ce run. Le journal conserve
l'avertissement du committer S3A standard et un retry transitoire du coordinateur
Kafka, sans échec du run. L'historique Jalon 1 est absent localement : la régression
complète reste non exécutée, aucune donnée historique régénérée.

**Prêt pour Phase 4, aucun blocage local observé** : les quatre checkpoints sont
durables et les sorties sont relisibles. Pour la démonstration officielle,
utiliser le producteur de production, laisser tourner suffisamment pour faire
avancer le temps événementiel, capturer les offsets/comptages, arrêter les
requêtes, produire pendant deux minutes et reprendre les mêmes checkpoints.
Comparer ensuite aux consumer groups en expliquant les offsets Spark distincts.
Cette démonstration et la consolidation finale ne sont pas exécutées ici.

## Phase 4 — interruption réelle, réconciliation et persistance

Cette phase réutilise **sans modification le pipeline et le producteur Phase 3**.
Les tests runtime et les 15 tests Python déjà réussis ne sont pas répétés.
`notebooks/validate_phase4.py` ajoute uniquement l'orchestration de la démonstration,
un oracle Python indépendant et un mode de contrôle après redémarrage.

### Reprise mesurée — PASS

Run **8ae839c066b04ed9a76b13c2f622c680**, de **00:31:58 à 00:37:24 UTC**, le
30 décembre 2026, **sortie 0 / PASS**. Topic à trois partitions
`phase4-8ae839c066b04ed9a76b13c2f622c680`, préfixe
`s3a://lake/validation/phase4/8ae839c066b04ed9a76b13c2f622c680/`.
Tous les objets restent présents. Les quatre requêtes de production utilisent
le trigger cinq secondes ; les lecteurs de KPI continuent pendant l'arrêt Silver.

L'arrêt de Silver est terminé à **00:33:34.957059 UTC** ; la reprise est demandée
à **00:35:35.240823 UTC**, soit **120,287036895 secondes monotones** sans ingestion.
Le producteur reste vivant, avec **2 400 publications supplémentaires** observées
entre les relevés Kafka stabilisé avant pause et en fin de pause. Le checkpoint
reste inchangé pendant l'arrêt. La nouvelle instance est démarrée à
00:35:35.492060 UTC ; `query.id` reste
`afa48fdf-6452-4673-805d-9c531ae428da`, nouveau `runId`
`a334ebe7-2c53-43c7-84cf-514f0d0b73f0`.

Les offsets ci-dessous sont des **fins exclusives** en ordre p0 / p1 / p2 :

| Moment | Fins Kafka | Offsets du dernier batch Spark committé | Batch | Silver | Gold |
|---|---|---|---:|---:|---:|
| Arrêt stabilisé | 444 / 410 / 456 | **394 / 368 / 404** | 12 | **1 151** | **2** |
| Fin des 120 s, avant redémarrage | **1 246 / 1 232 / 1 232** | 394 / 368 / 404 | 12 | 1 151, aucune écriture possible | lecteurs actifs |
| Rattrapage constaté, producteur encore actif | 1 294 / 1 289 / 1 281 | 1 277 / 1 262 / 1 271 | 14 | 3 741 | 2 |
| Deux producteurs terminés, avant marqueur | **1 369 / 1 355 / 1 384** | mêmes bornes | 19 | **4 038** | 2 |
| Après marqueur et finalisation | **1 369 / 1 355 / 1 385** | mêmes bornes | 21 | **4 039** | **6** |

Le journal conserve une annulation de job Parquet et ses `TaskKilled` lors de
`query.stop()` : le batch **13** était planifié dans `offsets/13` mais pas
committé. La reprise rejoue ce travail depuis le dernier commit **12**. Aucune
erreur de requête persistante n'est ignorée. Les avertissements de trigger
dépassé restent dans le journal : cette démonstration ne qualifie pas une latence
maximale de cinq secondes.

Le snapshot `live-before-stop.json` précède l'arrêt mais n'est pas atomique : les
requêtes avancent pendant les lectures batch. `stopped-before.json` fournit la
borne stabilisée. `offset-reconciliation.json` confirme **1 166** messages avant
cette borne, **1 151** clés uniques, **15** doublons métier ; après exécution,
les **4 109** identités Kafka sont uniques et contiguës dans les trois partitions.

### Réconciliation des publications et fenêtres — PASS

| Mesure finale | Résultat réellement contrôlé |
|---|---:|
| Messages Kafka | **4 109** = 4 événements de référence + 3 984 publications du premier processus + 120 du second + 1 marqueur |
| Événements invalides / rejetés par watermark Silver | **0 / 0** |
| Doublons métier ID/statut volontaires | **70** |
| Clés valides uniques / lignes Silver | **4 039 / 4 039**, égalité exacte des multiensembles de provenance et payload |
| Perte / duplication involontaire | **0 / 0** dans ce scénario |
| Gold tumbling finalisé | **6 lignes**, **1 397** commandes créées, **248 147,81 MAD** de CA livré |
| Sliding finalisé | **16 lignes**, comptes et ratios comparés à l'oracle indépendant |
| Sessions finalisées | **64 lignes**, comptes et durées observées/gap comparés à l'oracle indépendant |

Les quatre événements de référence ont été publiés explicitement à 00:00/00:02
pour obtenir deux fenêtres Gold clôturées avant la pause : une livraison à
100 MAD à Casablanca, une annulation à Rabat. Après publication réelle et
rattrapage, un événement `CLOCK-8ae839c066b04ed9a76b13c2f622c680` avance
explicitement le maximum événementiel de trente minutes. Le watermark final
est **00:55:55 UTC**. Ce marqueur reste dans Kafka/Silver ; son propre groupe
est encore ouvert et ne figure pas dans les sorties finales. Aucune durée de
trafic artificiellement accélérée n'est présentée comme une attente réelle.

Les deux processus réels emploient le même seed et des UUID différents ; leurs
IDs complets sont disjoints malgré des suffixes historiques communs dont
`ORD-0000001`. `producer-restart.json` contient les IDs observés ; les logs
enregistrent **3 984** puis **120** publications. Le contrôle hôte rapproche ces
valeurs des messages réellement présents dans Kafka. Les événements du simulateur
encore en attente à son arrêt ne sont pas comptés comme publications.

### Consumer groups — commande obligatoire exécutée

Commande réellement lancée pendant la pause puis après reprise :

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group phase4-observer-8ae839c066b04ed9a76b13c2f622c680 --describe
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
```

Le groupe est **un observateur distinct**, créé et committé manuellement une
seule fois à **394 / 368 / 404** pour rendre la comparaison visible. Il n'est
pas une requête Spark, n'a pas de membre actif et reste en retard après reprise.
Spark récupère ses propres offsets depuis son checkpoint ; il ne committe pas
ces bornes dans le groupe Kafka. Le lag observateur ne mesure donc pas le lag
Spark. Les commandes, leurs sorties intégrales et leurs codes de sortie figurent
dans `consumer-groups-during-pause.txt` et `consumer-groups.txt`.

### Exécution et preuves reproductibles

La capture combinée stdout/stderr a été exécutée ainsi :

```powershell
python -X utf8 -c "import subprocess,pathlib; p=pathlib.Path('notebooks/results/phase4/runtime-recovery-a.txt'); f=p.open('x',encoding='utf8'); r=subprocess.run(['docker','compose','exec','-T','-w','/workspace/notebooks','jupyter','python','-u','validate_phase4.py','--output','results/phase4/recovery-a'],stdout=f,stderr=subprocess.STDOUT); f.close(); print('PHASE4_EXIT',r.returncode); raise SystemExit(r.returncode)"
python -X utf8 scripts/collect_phase4_evidence.py notebooks/results/phase4/recovery-a --during-pause
# Après fin du driver, producteurs arrêtés :
python -X utf8 scripts/collect_phase4_evidence.py notebooks/results/phase4/recovery-a --restart
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_phase4.py --verify results/phase4/recovery-a
python -X utf8 scripts/collect_phase4_evidence.py notebooks/results/phase4/recovery-a
python -X utf8 scripts/capture_phase4_evidence.py notebooks/results/phase4/recovery-a
```

Le vérificateur de persistance a lui aussi son stdout/stderr capturé dans
`notebooks/results/phase4/runtime-persistence-a.txt`. Ne relancer ni `--output`
ni les captures avec les mêmes noms : les scripts refusent de remplacer les
preuves. Pour un autre run, choisir un nouveau dossier et de nouveaux journaux.

Résultats : [`validation.json`](../notebooks/results/phase4/recovery-a/validation.json),
[`runtime recovery`](../notebooks/results/phase4/runtime-recovery-a.txt),
[`offset-reconciliation.json`](../notebooks/results/phase4/recovery-a/offset-reconciliation.json).
Les snapshots de chaque étape, les échantillons de la pause, les messages Kafka
réels en JSONL, la progression des quatre requêtes, les trois tables finales,
`delta-history.json` et les fixtures explicites sont tous conservés sous
`notebooks/results/phase4/recovery-a/`.

### Persistance après redémarrage — PASS

Tous les producteurs et drivers sont arrêtés avant `docker compose restart kafka
minio`. Les deux services retrouvent l'état healthy à **00:37:49 UTC** ; leurs
volumes ne sont ni retirés ni recréés. Le journal intégral est `infra-restart.txt`.
Un nouveau driver Spark s'exécute de **00:38:08 à 00:38:59 UTC** : **sortie 0,
PASS**. Résultat : [`persistence.json`](../notebooks/results/phase4/recovery-a/persistence.json).

Les **quatre** requêtes reprennent leurs checkpoints exacts, conservent leurs
query IDs, lisent **zéro nouvelle entrée**. Les offsets Kafka restent
**1369/1355/1385**. Les **1 608** objets inventoriés avant redémarrage existent
avec la même taille. Les hashes SHA-256 des multiensembles de lignes sont
strictement identiques avant/après : Silver **4 039**, Gold **6**, sliding **16**,
sessions **64**. `offsets`, `commits` et `state` sont présents pour les quatre
checkpoints. La source Kafka et les tables ont donc persisté à travers ce
redémarrage contrôlé. Les états non sollicités par de nouvelles données ne font
pas l'objet d'un test de corruption octet par octet.

L'historique Delta observé comprend les versions **0 à 15**, toutes
`STREAMING UPDATE`. La version **2** publie les deux lignes de référence ; la
version **15** publie les quatre villes de la fenêtre 00:30–00:40, soit les six
lignes finales. Les autres commits peuvent publier zéro ligne, conséquence
normale des micro-batches avant finalisation. `DESCRIBE HISTORY` et la lecture
batch sont à nouveau exécutés par le driver neuf ; `persistence-history.json`
conserve cet historique relu.

### Captures réelles pour le futur rapport

**10 PNG**, accompagnés de vues HTML et de manifestes SHA-256 :
[`docs/screenshots/phase4/8ae839c066b04ed9a76b13c2f622c680/`](screenshots/phase4/8ae839c066b04ed9a76b13c2f622c680/).
Il s'agit de captures Edge de vues des données/commandes **réellement
enregistrées**, avec cette provenance indiquée à l'écran, et d'une capture
directe de l'interface Master Spark. Aucune interface MinIO fictive ni résultat
reconstitué à la main n'est présenté.

| Capture | Preuve source |
|---|---|
| `silver-minio-listing.png` | commande `mc ls --recursive` réelle sur Silver, partitions ville/date et journal de sink |
| `gold-minio-listing.png` | fichiers Parquet Delta et `_delta_log/` réels |
| `delta-history.png` | table native stdout de `DESCRIBE HISTORY`, sans reconstruction du texte |
| `window-results.png` | toutes les lignes Gold/sliding et six premières sessions ; fichiers JSON complets conservés |
| `recovery-progress.png` | durée monotone, offsets des checkpoints et comptes avant/après |
| `kafka-consumer-groups.png` | sorties intégrales du groupe observateur et de `--all-groups` |
| `producer-restart.png` | deux vrais processus, namespaces et logs de publication |
| `persistence-checkpoints.png` | redémarrage réel, hashes des tables et IDs des quatre checkpoints |
| `spark-master-live.png` | interface Master active, deux workers |
| `additional/lake-layers-listing.png` | extrait exact du `mc ls --recursive local/lake/` global montrant Bronze conservé et Silver/Gold isolés |

Le dernier extrait a été capturé séparément, pour conserver les neuf premières
captures intactes :

```powershell
python -X utf8 scripts/capture_phase4_evidence.py notebooks/results/phase4/recovery-a --only lake-layers-listing --output docs/screenshots/phase4/8ae839c066b04ed9a76b13c2f622c680/additional
```

### Préservation et prochaine étape

`notebooks/results/phase4/preservation.json` : **PASS**, les 25 fichiers
protégés Jalon 1 sont conformes, les preuves Partie 5 sauvegardées restent
cohérentes (total historique 480), et les deux volumes Compose du projet ont
leurs labels attendus. `evidence-preservation.json` confirme les **38 fichiers
de preuves Partie 5/Phase 3 et captures Partie 5 inchangés octet par octet**.
Aucun test live Partie 5 ou test réussi Phase 3 n'est répété. Les scripts Phase 3,
le producteur historique, les notebooks et rapports antérieurs restent intacts.
Compilation des trois nouveaux scripts et `git diff --check` passent.

**Prêt pour Phase 5 ; aucun blocage local observé.** Les résultats sont bornés
au scénario testé : arrêt contrôlé d'une requête avec micro-batch annulé, puis
redémarrage propre des services et driver neuf. Ce n'est pas une simulation de
crash brutal, perte de volume, corruption, expiration Kafka, panne réseau durable,
charge longue durée ou concurrence multi-driver. La limite d'état non borné de
la déduplication et l'absence de transaction globale entre tables restent
documentées dans Partie 6. Les sorties console ne garantissent pas l'exactly-once.

L'historique lake Jalon 1 reste absent et sa régression complète non exécutée.
Les destinations de qualification sont isolées ; aucune donnée historique n'est
inventée. Rapport final/PDF/soutenance à consolider uniquement en Phase 5,
**non exécutée ici**. Aucun AGENTS.md, commit, push, PR ou merge créé.

## Phase 5 — consolidation académique et contrôle final

Le [rapport final français](rapport-final.pdf) couvre les six parties en **dix
pages, couverture comprise**, avec sa [source éditable](rapport-final.html).
Le README est consolidé et le [guide de soutenance](soutenance-10-min.md) prépare
une présentation de dix minutes, démonstrations et questions comprises dans la
préparation. Aucun diaporama supplémentaire n'est imposé par le sujet.

La [matrice finale](verification-finale.md) rapproche chaque exigence et capture
obligatoire des pages du rapport. Les contrôles réels de compilation/pagination,
liens, chiffres, commandes et préservation sont sous `docs/final/`. Les **15 tests
unitaires existants passent** ; les scénarios Spark réussis et la reprise de
120 secondes ne sont pas rejoués. **140 fichiers préexistants protégés sont
inchangés**, dont les sources et PDF individuels, l'implémentation et les preuves.

Les temps de benchmark du rapport final viennent de la série JSON sauvegardée ;
les différences avec l'ancien PDF sont explicites. Le rapport distingue la
Partie 5, les fixtures Phase 3 et la reprise Phase 4. Les limites restent visibles :
historique lake Jalon 1 absent, interruption contrôlée plutôt que crash brutal,
état de déduplication non borné, garanties exactly-once propres aux sinks.

Consolidation terminée, sans modification de volume/checkpoint ni fonctionnalité
ajoutée au pipeline. Aucun AGENTS.md, commit, push, PR ou merge créé.

### Suivi de revue finale — trois P2

P2-1 : 64 fichiers vérifiés contre les blobs de `ce22c36`, 76 ajouts contre une
référence portable figée dérivée du manifeste initial inchangé. Texte CRLF/LF
normalisé, PDF/images strictement binaires ; **47/47 faux positifs éliminés**.
**24 tests passent**, dont neuf nouvelles régressions et le corpus complet de
140 fichiers converti en LF puis CRLF dans des répertoires temporaires.

P2-2 : le premier cadrage `WholeStageCodegen (4)` était insuffisant. Complément
concluant : nouvelle validation batch Partie 3 `b6d724f4862142b29db161888892e484`,
50 000 événements régénérés par le producteur file d'origine, chemins isolés.
Spark UI natif : SQL 0, job 5, véritable stage scheduler 13 ; six stages terminés
0, 1, 3, 6, 9, 13 et huit skipped, corroborés par API/event log. PDF **dix pages**,
capture lisible page 5, DAG et explain historiques conservés ; pages 1, 4, 5
inspectées. Les résultats historiques ne sont pas remplacés. Bilan et limites :
[complément P2-2](verification-finale.md#complément-p2-2--vrais-stages-du-scheduler--pass).

P2-3 : live streaming inclus à 4:00–6:00 dans les dix minutes, après préparation
du driver. Topic UUID et quatre checkpoints/sorties isolés ; nouveaux offsets,
compteur et événements Silver observables. Captures et batch en repli seulement.
Commandes PowerShell/Python et signatures de production vérifiées ; aides CLI
consultées sans publication. Le nouveau déroulé n'est pas exécuté dans ce suivi.

Détails, journaux et limites : [vérification finale](verification-finale.md),
`docs/final/p2-review/`. Aucun scénario réussi ni reprise de 120 s répété ;
implémentation de production, volumes, checkpoints et preuves conservés.

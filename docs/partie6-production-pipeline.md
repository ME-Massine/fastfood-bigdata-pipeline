# Partie 6 — pipeline de production, validation et reprise

Périmètre : sujet officiel `Projet_EcosystemeBigData2.pdf`, §3.6.2, points 1–7
(conception Phase 3, qualification Phase 4).
Base intégrée : `ce22c36`. Les sections de conception ci-dessous décrivent la
Phase 3. Le protocole de reprise Phase 4 figure en fin de document ; ses résultats
effectifs sont dans `jalon2-validation.md`. La consolidation du rapport de dix
pages (Phase 5) reste une étape distincte.

## Exécution

Réutiliser le cluster validé, sans rebuild ni suppression de données :

```powershell
docker compose up -d --no-build
docker compose ps
docker compose run --rm mc stat local/lake/bronze/reference/restaurants.json
# Seulement si le référentiel est absent :
docker compose run --rm mc cp /data/restaurants.json local/lake/bronze/reference/restaurants.json
# Terminal A, driver neuf, aucun autre écrivain Partie 6 :
docker compose exec -T -w /workspace/notebooks jupyter python -u part6_pipeline.py
# Terminal B, identifiants distincts à chaque lancement :
docker compose exec -T jupyter python -u /workspace/producer/production_producer.py --rate 20
```

`--seconds 60` borne le driver ; Ctrl+C arrête ses requêtes. Le producteur peut
être borné avec `--n 240`. La commande historique `producer.py --mode kafka`
conserve ses défauts de simulation, son format d'ID et ses valeurs par défaut ;
`producer.py --mode file` reste inchangé. Pour la production, employer le nouvel
entrypoint : `UUID-ORD-0000001`, même ID pour tous les statuts et doublons d'une
commande, UUID neuf par processus. Un seed identique ne réutilise plus les IDs.
Les anciennes collisions déjà stockées ne peuvent pas être réparées par ce
préfixage : la déduplication fusionne leurs mêmes couples ID/statut.

La Partie 5 peut conserver son archivage Bronze indépendant. La Partie 6 lit
directement Kafka ; elle n'ajoute pas un deuxième écrivain au Bronze existant.
Pour archiver tous les nouveaux événements, maintenir la requête Bronze Partie 5
active avec son propre checkpoint. Les autres consoles Partie 5 sont facultatives
pour l'exploitation. Les tests Partie 6 n'alimentent ni `orders`, ni le Bronze,
ni les destinations métier Silver/Gold.

## Étapes et stockage durable

```mermaid
flowchart LR
    K[Kafka orders] --> S[Schéma explicite, nettoyage, watermark, déduplication]
    R[Restaurants statiques] --> J[Jointure stream-static]
    S --> J --> P[Silver Parquet city/date]
    P --> T[Tumbling 10 min] --> D[Gold Delta]
    P --> W[Sliding 10 min / 5 min] --> C[Parquet annulation]
    P --> I[Sessions livreur 5 min] --> O[Parquet sessions]
```

| Requête | Destination | Checkpoint sous `s3a://lake/checkpoints/jalon2/` |
|---|---|---|
| `part6_silver` | `s3a://lake/silver/orders_clean/` | `part6_silver/` |
| `part6_tumbling_gold` | `s3a://lake/gold/kpi_city_10min/` | `part6_tumbling_gold/` |
| `part6_sliding` | `s3a://lake/gold/cancellation_city_sliding/` | `part6_sliding/` |
| `part6_sessions` | `s3a://lake/gold/courier_sessions/` | `part6_sessions/` |

Les quatre requêtes sont en append, trigger cinq secondes. Silver sépare
physiquement les opérateurs avec état : pas de déduplication et d'agrégation
chaînées dans un même plan. Chaque lecteur Silver utilise `SILVER_SCHEMA`
explicite et réapplique un watermark de dix minutes sur `event_time` (la
métadonnée du watermark ne traverse pas Parquet). Les trois agrégations ont
chacune leur état, offsets de fichiers et journal de commits. Le checkpoint de
Silver suit les offsets Kafka. Les chemins et plans doivent rester associés à
leurs checkpoints. Un seul driver propriétaire et un seul écrivain Delta par
table sur MinIO ; pas de changement de plan avec état sur un checkpoint existant.

Le référentiel est lu une fois au démarrage, avec `RESTAURANT_SCHEMA`, puis
diffusé en broadcast. Une référence vide ou des identifiants absents/dupliqués
font échouer le démarrage avant consommation. Conserver une version stable du
référentiel pendant une exécution/reprise pour éviter un enrichissement différent
des événements rejoués. Ce mécanisme ne gère pas les dimensions historiques.

## Nettoyage et enrichissement

`from_json(ORDER_SCHEMA)` conserve aussi `raw_json`, `topic`, `partition`, `offset`.
Avant le watermark et la déduplication : rejeter ID vide, timestamp nul/non
parsable, statut inconnu, ville hors des quatre villes du projet, nombre
d'articles non positif, montant/distance nuls, négatifs, NaN ou infinis.
Le schéma seul ne garantit pas cette validité. Les événements rejetés n'entrent
pas dans Silver et n'avancent pas son watermark. Ils restent consultables dans
Kafka tant que la rétention le permet, et dans Bronze si son archivage était actif.
Pas de quarantaine supplémentaire dans cette phase.

Jointure gauche sur `restaurant_id` : une référence inconnue ne supprime pas
l'événement. `reference_status` indique `matched`, `unmatched` ou `city_mismatch` ;
la ville de l'événement reste la clé des KPI et la référence fournit
`restaurant_name`, `restaurant_city`, `category`. Un livreur absent n'empêche pas
les KPI ville ; il est exclu des sessions. `distance_band` utilise les expressions
natives : `court` si < 2 km, `moyen` si 2–5 km inclus, `long` si > 5 km.
`date = to_date(event_time)` en UTC ; partitions physiques `city=…/date=…/`.

### Limite imposée par la déduplication demandée

Le code utilise exactement
`withWatermark("event_time", "10 minutes").dropDuplicates(["order_id", "status"])`.
Dans Spark 3.5.3, cette variante sait rejeter les événements déjà trop anciens,
mais **ne purge pas les clés de déduplication grâce au watermark**, car
`event_time` ne figure pas dans la clé stockée. L'état croît avec le nombre de
couples distincts pendant toute la vie du checkpoint. Surveiller
`stateOperators.numRowsTotal`, `memoryUsedBytes`, la taille du checkpoint et les
coûts de reprise. Un événement déjà vu avec un timestamp corrigé reste supprimé.
En cas de payloads divergents pour une même clé, la première occurrence traitée
gagne ; il ne s'agit pas d'une résolution des corrections métier.

Ne pas prétendre avoir un état borné à dix minutes. Ajouter le timestamp à la
clé changerait la définition des doublons. `dropDuplicatesWithinWatermark`
permettrait une autre politique bornée, mais remplacerait l'API expressément
exigée et n'est donc pas utilisé. Ne jamais supprimer le checkpoint pour réduire
l'état : une migration de politique nécessiterait une décision et une qualification.

## Définitions des indicateurs

Les fenêtres sont UTC, semi-ouvertes `[début, fin[`, alignées sur l'époque.
La date de chaque événement est son propre `event_time` ; les statuts d'une
commande peuvent donc contribuer à des fenêtres différentes.

| Indicateur | Définition |
|---|---|
| Tumbling 10 min : `order_count` | nombre d'événements `CREATED` dédupliqués ; comptabilise les commandes créées dans la fenêtre |
| `event_count` | tous les changements de statut dédupliqués, pour audit |
| `delivered_count` | nombre de `DELIVERED` dédupliqués |
| `revenue_mad` | somme des montants des seuls `DELIVERED`, calcul décimal à deux chiffres, zéro sinon |
| Sliding 10 min, pas 5 min | `cancelled_count / terminal_count`, où terminal = `DELIVERED` ou `CANCELLED` ; ratio dans [0,1], nul SQL si dénominateur zéro |
| Session par `courier_id`, gap 5 min | regroupement de tous les événements du livreur, y compris les statuts de commandes différentes ; chevauchements fusionnés |
| `observed_duration_seconds` | dernier événement moins premier événement ; un seul événement donne zéro |
| `inactivity_gap_seconds` | 300 secondes, paramètre de fermeture, distinct d'une durée de travail observée |
| `session_span_seconds` | fin de fenêtre session moins début, soit durée observée + gap ; la fin Spark inclut l'inactivité |

Les groupes sliding sans événement terminal sont conservés avec ratio nul,
pour ne pas transformer une absence de mesure en taux zéro. Les sessions
mesurent une activité observée ; elles ne prouvent pas une présence rémunérée.

Les sorties append ne publient que les fenêtres/sessions finalisées par le
watermark de leur propre requête. Sans nouveaux événements, le watermark ne
progresse pas : attendre dix minutes d'horloge ne clôt pas les derniers groupes.
Les événements en avance font avancer le maximum global ; le watermark n'est
pas propre à chaque ville/livreur. Le nettoyage doit être surveillé en production.

## Lecture batch et historique Delta

```powershell
docker compose exec -T -w /workspace/notebooks jupyter python part6_pipeline.py --inspect-gold
docker compose run --rm mc ls --recursive local/lake/silver/orders_clean/
docker compose run --rm mc ls --recursive local/lake/gold/kpi_city_10min/
```

`inspect_gold` exécute une lecture batch Delta et
`DESCRIBE HISTORY delta.\`s3a://lake/gold/kpi_city_10min\``.
La table doit avoir été créée par au moins un micro-batch. Une table vide peut
exister avant toute fenêtre finalisée. Le validateur effectue ces mêmes
opérations sur ses chemins isolés et sauvegarde lignes et historique réels.

## Garanties et limites de cette phase

Kafka est rejouable dans sa rétention ; checkpoint/state suivent les offsets
traités. Les sinks fichiers natifs utilisent leur journal `_spark_metadata` :
les lecteurs Spark doivent respecter ce journal pour ignorer les éventuels
fichiers orphelins. Delta associe les transactions de streaming à la requête et
au batch. Ces mécanismes permettent de concevoir une reprise sans double
publication avec le même checkpoint et une destination intacte. Une console,
une lecture récursive ignorant les journaux ou un nouveau checkpoint sur les
mêmes destinations n'apportent pas cette garantie.

La publication entre Silver et les trois sorties n'est pas une transaction
globale : elles peuvent être à des watermarks différents. La déduplication
métier ne garantit pas l'exactly-once du transport. Aucun test de panne, de
perte réseau, de stockage corrompu, de concurrence multi-driver ou d'arrêt
producteur pendant deux minutes n'est revendiqué ici. Le stockage S3A local
utilise le committer standard (avertissement Spark conservé dans les logs).
La qualification de reprise effective et la comparaison avec les consumer
groups Kafka font l'objet du protocole Phase 4 ci-dessous. Ne supprimer ni
checkpoints ni volumes.

Une reprise depuis Bronze nécessite de parser **`raw_json`** avec `ORDER_SCHEMA`,
en conservant la provenance Kafka, puis de passer les mêmes transformations.
Elle doit écrire dans de nouvelles destinations et de nouveaux checkpoints
coordonnés : changer une source Kafka en source fichiers sur son checkpoint
actuel n'est pas supporté. Le CLI de cette phase propose la source Kafka.

## Validation ciblée reproductible

```powershell
python -B -m unittest discover -s tests -v
# Crée automatiquement un dossier de résultats neuf ; journaliser stdout/stderr.
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_part6.py
python -B scripts/verify_part5_evidence.py --check-project-volumes
git diff --check
```

Le validateur refuse d'écraser son dossier local `--output`, crée un topic et
`s3a://lake/validation/part6/<UUID>/`, et conserve tout. Fixtures fixes, un ordre
d'arrivée déterministe sur une partition ; les deux workers exécutent les tâches.
Il réutilise les fonctions de production et des triggers `availableNow` pour
drainer des étapes bornées. Les redémarrages courts servent à injecter des lots
contrôlés ; ils ne remplacent pas la démonstration officielle de reprise.
Les résultats effectifs, commandes et éventuels essais en échec figurent dans
`jalon2-validation.md` et `notebooks/results/part6/`.

## Phase 4 — protocole de reprise et persistance

`notebooks/validate_phase4.py` réutilise sans modification les fonctions de
production de la Phase 3. Chaque exécution réserve un topic Kafka à trois
partitions et `s3a://lake/validation/phase4/<UUID>/` : référentiel figé,
`silver/orders_clean/`, trois sorties `gold/` et quatre `checkpoints/part6_*`.
Les preuves des phases précédentes et les destinations métier sont conservées.

Le test démarre les quatre requêtes avec le trigger de production de cinq
secondes et un vrai processus `production_producer.py --rate 20 --time-scale 1000`.
Quatre événements de référence explicitement enregistrés, trois fenêtres de dix
minutes avant la fenêtre courante, fournissent des fenêtres Gold finalisées avant interruption.
Ils servent au comptage avant/après ; il ne s'agit pas d'historique Jalon 1.

Après capture des offsets et des compteurs en activité, seule la requête Silver
d'ingestion est arrêtée. Le producteur reste vivant pendant au moins **120 secondes
réelles mesurées par `time.monotonic()`** ; Kafka est échantillonné toutes les
quinze secondes et le checkpoint arrêté doit rester inchangé. Les trois lecteurs
Silver restent actifs. Le redémarrage utilise la source, le plan, le sink et le
checkpoint exacts : `query.id` est conservé, `runId` change. Le rattrapage est
attendu jusqu'à dépasser les fins Kafka relevées pendant la pause.

Un arrêt peut interrompre un micro-batch en cours. `offsets/N` décrit alors un
lot planifié qui n'a pas forcément `commits/N`. La borne de reprise publiée
dans les preuves est celle du **dernier batch committé**, pas simplement le
plus grand fichier d'offset. Le lot non committé doit pouvoir être rejoué ;
le journal du sink évite une seconde publication s'il l'avait déjà finalisé.
Le snapshot en activité est indicatif, car les requêtes progressent pendant les
lectures. `stopped-before.json` est le relevé stabilisé pour la comparaison.

Après rattrapage, le premier producteur est arrêté proprement avec SIGINT et
flush ; le même entrypoint est relancé dans un deuxième processus avec le même
seed, pour 120 publications. Le contrôle vérifie dans Kafka deux UUID distincts,
des suffixes historiques communs (dont `ORD-0000001`), des IDs complets disjoints
et la correspondance clé Kafka / ID métier. Les événements encore en attente
dans le simulateur à son arrêt ne sont pas des publications Kafka : la garantie
mesurée porte sur les messages réellement présents dans le broker.

La réconciliation compare indépendamment les messages Kafka, les couples
ID/statut valides uniques et le multiensemble exact de provenance Silver
`(topic, partition, offset, raw_json)`. Les doublons volontaires du producteur
sont comptés séparément. Un unique événement `CLOCK-<UUID>` explicitement
enregistré avance ensuite le temps événementiel de trente minutes pour finaliser
les fenêtres des événements publiés. Il reste dans Kafka/Silver, et reste hors
des fenêtres finales Gold, sliding et session car son propre groupe est encore
ouvert. Ce procédé qualifie la finalisation sans revendiquer trente minutes de
trafic réel. Les trois tables sont comparées à des agrégations Python indépendantes
sur les messages uniques de Kafka, avec la même borne de watermark finalisée.

### Consumer groups et offsets Spark

`kafka-consumer-groups.sh --describe` montre les offsets committés dans Kafka
pour un groupe donné et leur écart avec les fins de logs. La source Kafka de
Structured Streaming 3.5.3 ne committe pas ces offsets ; sa reprise dépend des
journaux `offsets/`, `commits/` et de l'état de son checkpoint. Un
`startingOffsets=earliest` n'écrase pas un checkpoint existant. Ces mécanismes
sont décrits dans le [guide Kafka Spark 3.5.3](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-kafka-integration.html).

Pour rendre la différence visible, le test crée **un groupe d'observation
séparé**, `phase4-observer-<UUID>`, et lui committe manuellement une seule fois
les bornes Spark au début de l'arrêt. Ce groupe n'alimente aucun sink et ne
pilote aucune requête Spark. Sa description affiche donc un lag après reprise,
même lorsque les bornes Spark atteignent les fins Kafka. Il serait incorrect
d'interpréter ce lag d'observateur comme un retard Spark, ou de présenter ses
commits comme ceux de Structured Streaming. Les commandes `--group … --describe`
et `--all-groups --describe`, exécutées réellement, sont conservées.

### Ce que signifie exactly-once dans ce pipeline

| Élément | Condition et limite |
|---|---|
| Source Kafka | offsets rejouables tant que les segments sont conservés ; `failOnDataLoss=true` détecte certaines pertes, sans recréer les messages expirés |
| Checkpoints | conserver ensemble offsets, commits, state, source et destination ; même query ID et même plan lors de la reprise |
| Silver et autres sinks Parquet | sink streaming natif et `_spark_metadata` ; les lecteurs doivent respecter les fichiers committés ; un listing ou un glob peut exposer des fichiers temporaires/orphelins |
| Gold Delta | journal transactionnel et identité de requête/batch empêchent une seconde publication du même batch sur la même table |
| Déduplication métier | un couple ID/statut est conservé une fois ; cela ne prouve pas à lui seul l'exactly-once du transport ; état non borné avec l'API exigée, clés divergentes non réconciliées |
| Console | sortie de débogage sans journal transactionnel durable ; elle peut se répéter ou manquer après reprise, et ne constitue pas un sink exactly-once |
| Ensemble des tables | pas de transaction atomique globale entre Silver et les trois agrégats ; chacune a sa progression et son watermark |

Les garanties des sinks fichiers/console sont documentées dans le
[guide Structured Streaming 3.5.3](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-programming-guide.html#output-sinks) ;
le rôle du journal Gold est décrit dans la
[documentation Delta du sink streaming](https://docs.delta.io/delta-streaming/#delta-table-as-a-sink).
Le test qualifie un arrêt contrôlé et une reprise sans perte/duplication
**involontaire** des publications de ce scénario. Il ne constitue pas une preuve
universelle : crash brutal du driver/host, corruption, expiration Kafka,
concurrence de drivers sur MinIO, panne réseau durable et épuisement de l'état
restent non qualifiés. Les rejets métier ou de watermark sont des exclusions
intentionnelles à rapprocher séparément des publications.

### Persistance et captures

Une fois tous les producteurs et requêtes arrêtés, le test sauvegarde les
multiensembles de lignes (hash SHA-256 stable), les quatre checkpoints et
l'inventaire des objets. Kafka et MinIO sont redémarrés **sans retirer leurs
volumes**. `--verify` crée ensuite un driver Spark neuf, relit les quatre tables,
reprend les quatre requêtes sur les mêmes checkpoints, exige zéro nouvelle entrée
et vérifie les mêmes query IDs, les mêmes bornes Kafka et des sorties inchangées.
Les objets préexistants du préfixe sont aussi contrôlés par présence et taille ;
ce dernier contrôle n'est pas un hash du contenu de chaque fichier d'état.

`scripts/collect_phase4_evidence.py` enregistre les vraies sorties Docker,
consumer groups et listings MinIO. `scripts/capture_phase4_evidence.py` utilise
Edge/Playwright pour capturer des vues **explicitement étiquetées des sorties
enregistrées**, plus l'interface Master Spark active. Les captures ne simulent
pas une interface MinIO, ne remplacent pas les journaux et ne génèrent aucun
rapport final. Les fichiers source et captures ont un manifeste de hashes.

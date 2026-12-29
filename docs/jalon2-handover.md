# Passation Jalon 2 — fin de contribution après la phase 2

État au 29 décembre 2026 : phases 0 et 1 approuvées ; **phase 2 / Partie 5
réalisée et validée**. Les phases 3–5 reviennent au prochain contributeur.
La Partie 6 n'est pas implémentée ici.

## Travail terminé et état Git

`notebooks/part5_streaming.py` fournit la lecture Kafka, le schéma explicite
Partie 3, la console append, Bronze JSON avec checkpoint dédié, les compteurs
ville/statut en console complete et le watermark dix minutes.
`notebooks/validate_part5.py` exécute le producteur à 20/s, compare Kafka/Bronze
et démontre un rejet tardif reproductible sur une sonde avec état isolée.

Dernier résultat : **PASS**, run `97191e604f2848b5804eab8ca17bf38d`,
480 événements cumulés Kafka/Bronze, comptes natifs console égaux au batch
(16 groupes), un événement tardif rejeté de l'état mais conservé en JSON brut.
Preuves : `notebooks/results/part5/`, captures `docs/screenshots/part5/`,
théorie et annexe PDF dans `docs/partie5-structured-streaming.*`.
Voir `jalon2-validation.md` pour les commandes et limites exactes.

Branche : `feature/jalon2-part5-structured-streaming`, HEAD `f9bf562`.
Travail non commité. Les modifications approuvées préexistantes des phases 0–1
concernent README, Compose, Dockerfile, requirements, common/streaming,
smoke_phase1 et leurs résultats/documents. La phase 2 ajoute les deux scripts
Partie 5, les outils de preuve sous `scripts/`, les résultats/captures Partie 5,
son rapport et cette passation. Examiner `git status` avant toute opération.
Aucun AGENTS.md, commit, push, merge ou PR créé ; ne pas écraser le travail local.

## Architecture et décisions

```text
producer.py -> Kafka orders (3 partitions)
                 |-> Spark / from_json(ORDER_SCHEMA) -> console append
                 |-> Spark / mêmes données -> MinIO bronze/orders_raw/ (JSON)
                 |-> Spark / groupBy(city,status).count() -> console complete
```

`common/streaming.py` conserve les décisions de phase 1 : Spark 3.5.3,
connecteurs Kafka/S3A et Delta 3.3.0 disponibles, watermark dix minutes,
trigger cinq secondes, chemins Bronze/Silver/Gold. Les chemins Silver/Gold
sont des constantes prévues pour la suite : aucune table métier n'y est écrite.
Créer la session avec `get_streaming_spark` dans un kernel neuf ; la factory
Jalon 1 et ses notebooks restent intacts. Un seul driver écrivain par table Delta
sur ce stockage compatible S3 est prévu pour la suite.

Bronze est `s3a://lake/bronze/orders_raw/`, JSON Lines avec `raw_json` contenant
le payload Kafka exact, les champs typés et `(topic, partition, offset)`.
Pour la Partie 6, parser **`raw_json`** avec `ORDER_SCHEMA` ; le document Bronze
externe n'est pas directement le payload du producteur. Garder la provenance
pour qualifier pertes et doublons. Aucun filtre ou dédoublonnage appliqué ici ;
le schéma n'est pas une validation métier. Les compteurs comptent des événements
par statut avec leurs doublons, pas des commandes uniques tous statuts.

Checkpoints sous `s3a://lake/checkpoints/jalon2/` : `part5_raw_console/`,
`part5_bronze_json/`, `part5_city_status/`. Chaque requête en est propriétaire ;
un seul driver utilise ces sorties à la fois. Les checkpoints priment sur
`startingOffsets`. Conserver le checkpoint Bronze avec sa destination et les
offsets Kafka disponibles. Ne pas changer source, sink ou plan avec état en
réutilisant aveuglément un checkpoint, ni effacer l'ancien pour contourner un échec.

Le watermark ne filtre pas le brut ni ne purge les compteurs complete. La sonde
groupe par timestamp exact en append/mémoire, sans fenêtre métier. Elle ne sert
pas de pipeline de production et n'est pas récupérable depuis sa table mémoire.
Chaque validation crée donc un topic et un préfixe de sonde uniques, conservés.

## Commandes de lancement et validation

PowerShell à la racine, Docker Desktop actif, autres sessions Spark arrêtées :

```powershell
docker compose config --quiet
docker compose up -d --no-build
docker compose ps
# Si l'image manque : docker compose build spark-master, puis up --no-build.
# Terminal A :
docker compose exec -w /workspace/notebooks jupyter python part5_streaming.py
# Terminal B :
docker compose exec jupyter python /workspace/producer/producer.py --mode kafka --rate 20
# Ctrl+C dans chaque terminal pour terminer.
```

Pour vérifier les preuves déjà enregistrées, sans Docker ni nouvelle exécution Spark :

```powershell
python -B scripts/verify_part5_evidence.py
python -B -m unittest discover -s tests -p test_verify_part5_evidence.py -v
```

Le vérificateur compare les 25 fichiers protégés aux blobs de la révision Git
enregistrée dans `jalon2-baseline.json`, avec normalisation CRLF/LF pour le texte
et comparaison exacte pour les binaires. Python, Git et les objets de cette révision
doivent être disponibles ; compléter l'historique d'un clone superficiel si nécessaire.
La vérification standard ne demande aucun volume et n'écrit aucun fichier.
Pour contrôler en plus la présence et les labels des volumes du projet courant :

```powershell
python -B scripts/verify_part5_evidence.py --check-project-volumes
```

Les noms sont résolus via `docker compose config --format json` ; les labels
`com.docker.compose.project` et `com.docker.compose.volume` sont vérifiés. Les
volumes étrangers n'interviennent pas. Ce contrôle vérifie l'existence et la
propriété, pas le contenu du lake ni une reprise.

Pour un lancement borné : ajouter `--seconds 45` au script Partie 5.
Pour la validation, arrêter le driver et les producteurs externes :

```powershell
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_part5.py
docker compose run --rm mc ls --recursive local/lake/bronze/orders_raw/
docker compose run --rm mc ls --recursive local/lake/checkpoints/jalon2/
python -B scripts/verify_part5_evidence.py
```

Le validateur ajoute 240 événements à 20/s et accélère les statuts (`--time-scale
1000`). Les données et checkpoints sont conservés. Les IDs du simulateur
recommencent à chaque lancement : ne pas supposer les IDs de deux runs disjoints.
Les preuves locales sont réécrites ; archiver `notebooks/results/part5/` et les
captures avant de les actualiser. Capturer stdout/stderr comme dans la validation.
Captures optionnelles : `python scripts/capture_part5_evidence.py`
(Python hôte, `playwright==1.66.1`, Edge ; `mistune` existe dans Jupyter).

Volumes logiques Compose : `kafka-data` et `minio-data`. Leurs noms réels dépendent
du projet Compose ; le contrôle optionnel les découvre sans nom global codé en dur.
`docker compose down` les conserve.
Ne pas supprimer de volumes ou données. Les topics/préfixes smoke et validation
restent volontairement présents ; aucun nettoyage automatique.
Kafka : `kafka:9092` dans Docker, `localhost:9094` sur l'hôte. UIs et identifiants
locaux de développement : voir README.

## Exigences restantes — phases 3–5 / Partie 6

Reprendre le plan approuvé des phases suivantes et le sujet officiel §3.6 :

1. Nettoyage et `dropDuplicates(["order_id", "status"])` avec watermark ; définir
   le traitement des données invalides et la reprise depuis Bronze/Kafka.
2. Jointure stream-static restaurants et `distance_band`. Le référentiel est
   dans `data/restaurants.json` ; **il reste à le copier dans MinIO** (commande README).
3. Silver Parquet `lake/silver/orders_clean/`, partitions ville/date.
4. Tumbling dix minutes (volume/CA), sliding dix minutes / pas cinq minutes
   (annulation), sessions livreur / inactivité cinq minutes.
5. Gold Delta `lake/gold/kpi_city_10min/`, lecture batch et `DESCRIBE HISTORY`.
6. Reprise officielle : arrêter la requête, produire pendant **deux minutes**,
   redémarrer avec checkpoint, conserver offsets et comptages avant/après ;
   `kafka-consumer-groups.sh --describe`, avec explication des offsets Spark
   distincts des commits de groupes Kafka.
7. Qualification exactly-once adaptée au sink, théorie Partie 6, captures des
   couches Silver/Gold et de Delta, soutenance et rapport final **dix pages max**.
   L'annexe Partie 5 de sept pages est un matériau de passation ; l'intégration
   au rapport final nécessite une synthèse. Rapport/PDF Jalon 1 conservés.

## Limites et points bloquants

- Aucun blocage restant pour la Partie 5 sur le cluster local observé.
- Historique et anciennes couches Jalon 1 absents localement ; **régression complète
  Jalon 1 non exécutée**. Les 25 fichiers initiaux contrôlés sont inchangés, les
  18 volumes initiaux et les deux volumes projet étaient présents sur la machine
  d'origine. Cette observation n'est pas un prérequis sur une autre machine. Récupérer les données
  existantes si disponibles ailleurs ; ne pas régénérer puis revendiquer les anciens chiffres.
- Référentiel à charger avant l'enrichissement Partie 6 ; préserver les autres chemins.
- Un broker / MinIO local, validation courte ; pas de panne réelle, haute disponibilité,
  charge longue durée, garantie exactly-once ou reprise de deux minutes qualifiée.
- Données de démo cumulatives dans `orders` et Bronze, à distinguer des données historiques.
- Premier essai de validation conservé en échec ; défaut de durée de vie AdminClient
  corrigé, run suivant PASS. Les captures affichent les logs sauvegardés.

La contribution s'arrête ici ; aucune implémentation Partie 6 / phases 3–5 ajoutée.

## Audit facultatif de la machine d'origine

`python -B scripts/verify_part5_evidence.py --audit-original-host` contrôle les
SHA-256 exacts du snapshot initial et la conservation de son inventaire global de
volumes, y compris ceux d'autres projets. Ce mode est réservé à cette machine :
un checkout LF peut passer l'intégrité portable tout en différant de ses anciens
hashes CRLF. `jalon2-baseline.json` et `preservation.json` restent inchangés comme
preuves historiques. Les résultats actuels portables et Docker sont distincts :
`portable-verification.json` et `project-volume-verification.json` sous
`notebooks/results/part5/`. L'option `--output <chemin.json>` enregistre un nouveau
résultat seulement sur demande explicite ; ne pas écraser les anciennes preuves.

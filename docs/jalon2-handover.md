# Passation Jalon 2 — livrables finaux consolidés

## État actuel — Phase 5 terminée

Suivi de revue P2 : vérification finale portable contre `ce22c36` et référence
figée des ajouts, 47 faux positifs CRLF/LF éliminés ; **24 tests passent**.
PDF reconstruit en dix pages ; complément P2-2 : véritable stage scheduler 13
visible en page 5, job 5 / SQL 0, nouvelle validation batch isolée `b6d724f4…`.
DAG et explain historiques conservés ; six stages terminés corroborés par
Spark UI, API et event log. Ce run ne remplace pas les résultats Jalon 1.
Soutenance : live obligatoire 4:00–6:00,
driver préparé avant le passage, topic/sorties/checkpoints de démonstration
isolés. Commandes de soutenance contrôlées statiquement ; aucune nouvelle
exécution streaming ni reprise de 120 s. Seule la requête batch Partie 3 est
réexécutée pour compléter la preuve manquante du scheduler.
Résultats et limites : [vérification finale](verification-finale.md),
`docs/final/p2-review/`. Les bilans initiaux ci-dessous restent historiques.

**Rapport final français de 10 pages, couverture comprise**, regroupant les
six parties et les dix figures de preuve. Livrables :
[PDF](rapport-final.pdf), [source HTML/CSS éditable](rapport-final.html),
[README](../README.md), [guide de soutenance de dix minutes](soutenance-10-min.md)
et [matrice de conformité](verification-finale.md).

La compilation et l'inspection des dix pages confirment la pagination, les
captures lisibles et l'absence de débordement. Les valeurs balisées sont
confrontées aux JSON réels ; les tableaux Jalon 1 et Gold sont rapprochés des
preuves. Les liens locaux du PDF sont relatifs au dépôt et n'incluent plus de
chemin absolu propre à la machine. Contrôles sous `docs/final/`.

Les **15 tests unitaires existants passent** (3,627 s, journal conservé), sans
nouvelle exécution des scénarios Spark ou de reprise de 120 s. Les **140 fichiers
sources/preuves protégés au début de cette phase restent identiques** ; les
rapports individuels Jalon 1 et Partie 5, leurs sources, l'implémentation et les
captures originales sont conservés. Aucun volume/checkpoint n'est modifié.

Les divergences de temps entre le vieux PDF Jalon 1 et la série JSON sont
signalées : le rapport final cite les JSON conservés, sans inventer de nouvelle
mesure. Fixtures Phase 3 et reprise Phase 4 sont séparées. Les limites historiques,
le caractère contrôlé de l'interruption, l'état de déduplication non borné et les
garanties propres aux sinks figurent dans le rapport et le guide.

La soutenance reste à présenter par le binôme ; aucune publication Git n'est
effectuée ici. Aucun AGENTS.md, commit, push, PR ni merge créé. Les sections
ci-dessous conservent la passation historique des phases précédentes.

## État historique — fin de Phase 4, 30 décembre 2026

**PASS : reprise réelle, persistance et IDs entre processus qualifiés**, sur
le pipeline Phase 3 inchangé et des chemins dédiés. Aucun test Phase 3 déjà
réussi n'est relancé ; les preuves antérieures sont conservées.

Run **8ae839c066b04ed9a76b13c2f622c680** : ingestion arrêtée **120,287 secondes**
pendant que le producteur publie **2 400** nouveaux messages. Même checkpoint,
même query ID après reprise. Offsets Spark p0/p1/p2 : **394/368/404 →
1369/1355/1385** ; Silver **1 151 → 4 039** lignes. Réconciliation finale :
**4 109** messages Kafka, **70** doublons métier, **4 039** événements uniques ;
**zéro** perte/duplication involontaire. Gold **2 → 6** lignes, CA livré final
**248 147,81 MAD**, **16** sliding et **64** sessions. Deux vrais processus
producteurs avec même seed ont des IDs complets disjoints. Les seeds et le
marqueur futur de finalisation sont explicitement enregistrés.

Kafka et MinIO sont redémarrés sans retirer de volumes ; un driver neuf reprend
les quatre checkpoints, avec les mêmes query IDs et zéro nouvelle entrée. Les
hashes des quatre tables sont inchangés ; les **1 608** fichiers inventoriés
avant redémarrage restent présents à la même taille. Cette vérification ne
constitue pas un hash de tous les fichiers d'état ni une panne brutale simulée.

Commandes consumer groups effectivement exécutées. Le groupe
`phase4-observer-<UUID>` est un **observateur séparé**, committé une seule fois
aux offsets initiaux pour illustrer son lag ; il n'est pas le groupe de commits
Spark. La reprise Spark suit les journaux du checkpoint.

Ajouts Phase 4 : `notebooks/validate_phase4.py`,
`scripts/collect_phase4_evidence.py`, `scripts/capture_phase4_evidence.py`.
Preuves : `notebooks/results/phase4/recovery-a/`, journaux runtime dans
`notebooks/results/phase4/`, captures sous
`docs/screenshots/phase4/8ae839c066b04ed9a76b13c2f622c680/`.
Voir `jalon2-validation.md` pour les tableaux avant/après et
`partie6-production-pipeline.md` pour les garanties et limites exactly-once.

**Prêt pour Phase 5, sur demande uniquement** : les captures et résultats sont
disponibles pour la synthèse du rapport de dix pages et la soutenance. Ne pas
relancer les scripts avec les mêmes dossiers (création exclusive des preuves).
Les sorties de qualification restent sous `lake/validation/phase4/<UUID>/` ;
les destinations métier et checkpoints précédents ne sont pas modifiés.
L'historique Jalon 1 reste absent. Crash brutal, rétention Kafka expirée,
corruption, panne réseau durable, multi-driver MinIO et croissance longue de
l'état de déduplication ne sont pas qualifiés. Aucun AGENTS.md, commit, push,
PR, merge ou consolidation Phase 5 effectué.

## État historique — fin de Phase 3

Reprise depuis le merge Partie 5 **`ce22c36`**, branche
`feature/jalon2-part6-production-pipeline`. **Phase 3 / Partie 6 implémentée et
validée**, sans commit/push/PR/merge. Les sections Partie 5 ci-dessous sont
conservées comme passation historique ; leurs mentions « non implémentée »
décrivent la fin de Phase 2 et sont remplacées par ce nouvel état.

- `notebooks/part6_pipeline.py` : Kafka avec schéma explicite, nettoyage,
  watermark dix minutes, API exacte `dropDuplicates(["order_id", "status"])`,
  enrichissement restaurants, distances, Silver Parquet ville/date ; trois
  lecteurs Silver indépendants pour tumbling dix minutes vers Gold Delta,
  sliding dix minutes/pas cinq minutes et sessions livreur gap cinq minutes.
- Checkpoints stables `part6_silver`, `part6_tumbling_gold`, `part6_sliding`,
  `part6_sessions` sous `s3a://lake/checkpoints/jalon2/`, distincts de Partie 5.
- `producer/production_producer.py` : UUID par lancement, mêmes IDs pour un
  cycle et ses doublons ; producteur original/default/file inchangé.
- `notebooks/validate_part6.py` : fixtures déterministes, chemins/topics uniques,
  Silver et les trois fenêtres réellement exécutés, batch Delta et historique.
- `docs/partie6-production-pipeline.md` : commandes, définitions, décisions,
  garanties et limite d'état non borné de la déduplication exigée.

Run **b81e61c7f130489fb4ed32140de983cd : PASS**, sortie 0, deux workers.
**11** événements uniques Silver initiaux (21 entrants, 8 invalides, 2 doublons),
**3** lignes Gold / **230 MAD** livrés, **7** fenêtres sliding, **3** sessions.
Un événement tardif rejeté, un événement dans le watermark accepté ; Silver
final **13** lignes. Quatre checkpoints durables vérifiés. **15 tests Python
passent**. Résultats et logs réels : `notebooks/results/part6/attempt1/`,
`notebooks/results/part6/runtime-attempt1.txt`. Détail : `jalon2-validation.md`.

Le référentiel canonique, absent au contrôle, est maintenant copié dans MinIO à
`lake/bronze/reference/restaurants.json`. Les tests utilisent leur propre copie
isolée à deux restaurants. Les chemins métier Silver/Gold restent disponibles
pour une première exécution ; les résultats de qualification sont isolés. Aucun
volume/checkpoint supprimé. Les 25 fichiers protégés Jalon 1 et les preuves
Partie 5 sont conservés ; données historiques Jalon 1 toujours absentes.

**Prochaine étape : Phase 4 uniquement, sur demande.** Aucun blocage local
observé. Qualifier l'arrêt/reprise avec production pendant deux minutes et les
offsets/comptages, puis comparer aux consumer groups Kafka. Cette démonstration
et l'affirmation d'exactly-once après panne restent ouvertes. La consolidation
du rapport de dix pages appartient à la Phase 5. Ne pas réutiliser un checkpoint
Partie 5 pour un plan Partie 6 ; ne supprimer aucun checkpoint ni volume.

## Passation historique — fin de Phase 2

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

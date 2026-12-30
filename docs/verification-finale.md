# Vérification finale — Phase 5

Le sujet officiel impose un rapport PDF de dix pages maximum, les six parties,
les captures obligatoires et une soutenance de dix minutes. Aucun diaporama
n'est exigé. La consolidation initiale réutilisait les preuves existantes.
Le complément P2-2 ci-dessous ajoute uniquement une validation batch Partie 3
isolée ; aucun streaming ni scénario de reprise n'est relancé.

Les trois P2 de la revue finale ont été traités dans le périmètre décrit en fin
de document : contrôle portable, véritables stages scheduler Partie 3 et live
obligatoire dans le déroulé. Les preuves runtime originales restent intactes.

## Livrables

- [Rapport final français](rapport-final.pdf), **10 pages, couverture comprise**.
- [Source HTML/CSS éditable](rapport-final.html), mise en page A4 et liens vers les preuves.
- [Guide de soutenance](soutenance-10-min.md), déroulé de dix minutes et commandes proposées.
- [README final](../README.md), exécution des six parties, validation, reprise et limites.
- [Contrôles automatisés du PDF](final/pdf-checks.json) et vérification statique finale sous `docs/final/`.

Les rapports individuels [Jalon 1](rapport.pdf) / [source LaTeX](rapport.tex) et
[Partie 5](partie5-structured-streaming.pdf) / [source Markdown](partie5-structured-streaming.md)
restent intacts, de même que leur HTML et toutes les preuves runtime.

## Compilation reproductible, uniquement sur l'hôte

Python, Microsoft Edge et les bibliothèques hôte déjà utilisées pour les captures
(`playwright`, `pypdf`) sont nécessaires. Aucune dépendance de l'image Spark n'est
modifiée. Si elles manquent : `python -m pip install playwright pypdf` ; Edge doit
être installé, il n'est pas téléchargé par ce script.

```powershell
python scripts/build_final_report.py --previews
python scripts/verify_final_deliverables.py
python -B -m unittest discover -s tests -v
python -B scripts/verify_part5_evidence.py
docker compose config --quiet
git diff --check
```

Le script ouvre la source locale dans Edge, vérifie les images et les liens
locaux, confronte les valeurs balisées aux JSON réels, refuse tout débordement
de page puis génère `docs/rapport-final.pdf`. Les dix PNG de mise en page sont
des aperçus du rapport, pas de nouvelles captures d'exécution.

## Matrice sujet / livrable

| Exigence officielle | Couverture du rapport | Preuve / limite |
|---|---|---|
| §3.1 cluster, rôle driver/executors/manager/SparkContext, limites MapReduce | p. 2, une page | Master et ressources historiques, Compose ; image commune et connecteurs |
| §3.2 RDD, filtre, CA, panier, top 5, lineage, actions, DAG/shuffle | p. 3 | `part2.json`, notebook 02, capture DAG trois stages ; pas de régression historique actuelle |
| §3.3 schémas, DataFrame/SQL, catégorie, UDF/native, Parquet ville, explain, API/temps | p. 4–5 | Notebook 03, `part3.json`, explain et DAG historiques ; nouvelle Spark UI job 5 / SQL 0 / stage scheduler 13 |
| §3.4 graphe, degrés, PageRank, composantes, motifs/recommandation, messages, Pregel | p. 6 | `part4.json`, notebook 04 et captures PageRank/composantes |
| §3.5 lecture Kafka, from_json, console append, Bronze, compteurs complete, watermark, théorie | p. 7 | Run Partie 5, 480 événements / 16 groupes ; sonde tardive distincte |
| §3.6 nettoyage/déduplication/enrichissement, Silver, trois fenêtres | p. 8 | Fonctions production ; fixtures Phase 3 séparées de Phase 4 |
| §3.6 Gold Delta, batch/historique, arrêt deux minutes, offsets/consumer groups | p. 9–10 | Run Phase 4, 120,287 s, 4 109 / 70 / 4 039, offsets finaux identiques |
| §3.6 exactly-once et console | p. 10 | Garanties conditionnelles par sink, checkpoints durables, état non borné, absence de transaction globale |
| §4.1 dépôt et instructions | Couverture, README | URL du dépôt existant ; publication/commit/PR exclus de cette intervention |
| §4.1 rapport ≤ 10 pages | PDF final | Couverture incluse, contrôle `pypdf` et inspection visuelle |
| §4.1 soutenance dix minutes | Guide séparé | Streaming live obligatoire à 4:00–6:00, préparation du driver avant le passage, questions à 8:00–10:00 |

## Captures obligatoires présentes dans le PDF

| Capture du sujet | Page / figure | Fichier source conservé |
|---|---|---|
| Spark Master, deux workers | p. 2, fig. 1 | `p1_spark_master_2_workers.png` |
| DAG/stages Partie 2 | p. 3, fig. 2 | `p2_dag_ca_par_ville.png` |
| explain(True) Partie 3 | p. 4, fig. 3 | `p3_explain_true.png` |
| DAG/plan SQL et identifiant de stage Partie 3 | p. 5, fig. 4 | `p3_dag_jointure.png`, bloc WholeStageCodegen (4), filtre, broadcast et jointure visibles |
| Top 10 PageRank / composantes | p. 6, fig. 5–6 | `p4_pagerank_top10.png`, `p4_composantes_connexes.png` |
| Plusieurs micro-batches console | p. 7, fig. 7 | `part5/console-complete.png`, deux extraits distincts |
| DESCRIBE HISTORY Delta | p. 9, fig. 8 | capture Phase 4 `delta-history.png` |
| kafka-consumer-groups.sh --describe | p. 10, fig. 9 | capture Phase 4 `kafka-consumer-groups.png` |
| mc ls récursif, Bronze/Silver/Gold | p. 10, fig. 10 | capture Phase 4 `additional/lake-layers-listing.png` |

Les cadrages sont des fenêtres CSS sur les pixels originaux, sans modifier les
PNG sources. Ils sont signalés en légende et les fichiers complets restent
consultables. Les vues Phase 4 sont explicitement des captures de sorties
enregistrées ; elles ne sont pas présentées comme des interfaces d'exploitation.

## Cohérence et scénarios

| Série | Résultats retenus | Source |
|---|---|---|
| Jalon 1 historique | 50 000 événements, 15 511 livraisons uniques ; graphe 3 713/10 540, quatre composantes | JSON Partie 2/3/4 et notebooks conservés |
| Partie 5 / Phase 2 | 480 cumulés, 16 groupes ; une exclusion de l'état, conservation brute | run `97191e604f2848b5804eab8ca17bf38d` |
| Partie 6 / Phase 3 | Silver initial 11, final 13 ; Gold 3 / 230 MAD ; sliding 7, sessions 3 | run `b81e61c7f130489fb4ed32140de983cd` |
| Partie 6 / Phase 4 | 4 109 messages, 70 doublons métier, 4 039 Silver ; Gold 6 / 248 147,81 MAD ; sliding 16, sessions 64 | run `8ae839c066b04ed9a76b13c2f622c680` |

Les temps du PDF Jalon 1 ne correspondent pas tous à la série JSON actuelle
(par exemple CA RDD 50 000 : 0,47 s dans l'ancien PDF contre 0,658 s dans le JSON).
Le rapport final retient explicitement `part3.json`, sans altérer le PDF ancien
ni inventer une nouvelle mesure. Le benchmark 500 000 utilise dix copies avec
les mêmes IDs, dédupliquées. Le broadcast n'est pas proclamé plus rapide quand
la mesure sauvegardée indique le contraire.

## Limites conservées

Historique lake Jalon 1 indisponible pour une régression ; interruption contrôlée
et non crash brutal ; état de déduplication non borné ; rétention Kafka et
stockage/checkpoints nécessaires ; garanties propres aux sinks et console sans
exactly-once. Pas de validation multi-driver, corruption, panne réseau durable
ou charge longue durée. Les seeds/marqueur de Phase 4 restent identifiés.

Les résultats des vérifications réellement exécutées en Phase 5 sont ajoutés
ci-dessous après compilation et inspection du PDF. Aucun résultat runtime
antérieur n'est réécrit pour marquer cette phase terminée.

## Résultats initiaux — avant corrections P2

| Contrôle | Résultat |
|---|---|
| PDF / couverture | **10 pages A4**, pagination 1/10 à 10/10, couverture incluse |
| Images / figures | **11 insertions d'images, 10 figures** ; deux cadrages de la même capture console pour les micro-batches |
| Mise en page | Aucun débordement des dix pages ; corps 10 pt, tableaux 8,8 pt, légendes 8 pt ; cadrages signalés |
| Faits liés aux JSON | **30 valeurs** vérifiées pendant la compilation |
| Tableaux chiffrés | CA/panier Jalon 1 et six lignes Gold contrôlés contre les JSON, totaux Gold recomposés |
| Liens HTML/PDF | **21 liens locaux HTML**, **24 annotations PDF relatives** (des libellés repliés peuvent produire plusieurs annotations) |
| Liens Markdown | **46 liens locaux** README/guide/matrice valides, ancres comprises après clôture du bilan |
| Commandes | **10 scripts ciblés** parsés sans import/exécution ; **19 jeux d'options CLI** valides et la commande Python batch du guide syntaxiquement valide |
| Tests unitaires existants | **15 PASS, sortie 0**, 3,627 s, [journal](final/unit-tests.txt) |
| Préservation | **140 fichiers inchangés** au SHA-256 ; rapports individuels, implémentation et preuves compris |
| Vérificateur Partie 5 | PASS : 25 fichiers protégés conformes, preuves historiques 480 cohérentes |
| Compose / Git | `docker compose config --quiet`, compilation des nouveaux scripts et `git diff --check` passent |

Sources machine : [contrôles PDF](final/pdf-checks.json),
[contrôles statiques](final/static-checks.json),
[préservation Partie 5](final/part5-preservation.json),
[inventaire des entrées préservées](final/preserved-inputs.json).

Versions hôte observées : **Playwright 1.66.1**, **pypdf 7.4.2**, Microsoft Edge.
Le PDF est généré depuis HTML puis ses liens locaux sont rendus relatifs ; il
peut accompagner une copie du dépôt sans exposer le chemin utilisateur de la
machine de développement. L'ouverture d'un lien vers JSON/Markdown dépend du
lecteur PDF ; les mêmes liens restent utilisables depuis la source HTML.

Les dix pages du **PDF effectivement compilé** ont été rasterisées et inspectées
avec PyMuPDF **1.26.7**, installé seulement dans un répertoire temporaire de
l'hôte. Le document ne nécessite aucune réparation (`is_repaired = false`).
Les rendus sont sous `docs/final/pdf-render/`, les aperçus de mise en page sous
`docs/final/previews/`. PyMuPDF n'est pas requis pour reconstruire le PDF et
aucune dépendance de l'image Spark n'est modifiée.

Le premier passage du vérificateur statique a découvert une erreur dans son
propre motif de détection des noms de scripts (un suffixe de
`verify_part5_evidence.py` était pris pour un script notebook). Ce motif a été
corrigé ; le contrôle passe ensuite. Aucun défaut runtime ni nouvelle exécution
métier n'en découle. La compilation du navigateur peut signaler une incohérence
de taille du trailer de son PDF intermédiaire ; la réécriture finale et le rendu
indépendant valident le document livré sans réparation.

## Corrections de la revue finale — P2-1 à P2-3

**P2-1 — PASS.** Le vérificateur final réutilise `command`, `is_text`, `require`
et les règles du vérificateur Partie 5. Les **64 fichiers présents dans
ce22c36b113d08e4aa8c6cb62a8a3cebe5ce445f** sont comparés aux blobs de ce commit,
indépendamment de HEAD et de l'index courant. Les **76 ajouts postérieurs** ne
figurent pas dans ce commit : leur [référence figée](final/preservation-reference.json)
a été créée seulement après confirmation des **140 hashes originaux identiques**.
Le manifeste `preserved-inputs.json` reste inchangé ; son contenu est lié à la
référence par un digest JSON canonique, insensible aux fins de ligne du manifeste.
Ne pas régénérer la référence depuis les fichiers à vérifier.

Pour le texte UTF-8, seul `CRLF → LF` est toléré. Espaces, BOM, caractères et CR
isolés restent contrôlés. Les **PDF, y compris ASCII, et PNG sont strictement
binaires**. Les neuf nouveaux tests passent, dont l'ensemble réel des **140
entrées en LF puis CRLF**, avec **47/47 faux positifs éliminés** ; altérations
textuelles/binaires, mauvais arbre courant, fichier manquant et manifeste changé
sont rejetés. Suite complète : **24 tests PASS, zéro erreur/échec, 14,453 s** ;
le [journal P2](final/p2-review/unit-tests.txt) complète le journal initial conservé.
Le **vérificateur final complet** passe aussi dans deux copies temporaires du
dépôt, l'une entièrement LF et l'autre CRLF : **sortie 0, 140 entrées intactes,
47 faux positifs éliminés et dix pages PDF dans les deux cas**. Les objets Git
de référence sont partagés en lecture seule ; aucun commit n'est créé.

**P2-2 — premier cadrage insuffisant, remplacé par le complément ci-dessous.** Le cadrage initial de la page 5 montrait
lisiblement **WholeStageCodegen (4)**, sa durée, Filter, BroadcastExchange et
BroadcastHashJoin. Les DAG/stages 5–7 Partie 2 (p. 3) et explain Partie 3 (p. 4)
restent visibles. Le texte distingue explicitement **bloc de génération de code
SQL** et **stage du scheduler** : la capture existante ne contient pas de tableau
des stages du scheduler ni leurs identifiants. Aucun de ces identifiants n'est
inventé. Le PNG original reste au même SHA-256. PDF reconstruit : **10 pages A4,
couverture incluse**, 10 figures, 30 faits vérifiés, aucun débordement DOM.
Les dix pages de cette version du PDF avaient été rendues ; les pages **3, 4 et 5** avaient été
inspectées visuellement : textes, identifiant et nœuds utiles lisibles, sans
clipping de ces éléments. `is_repaired = false` ; 24 liens PDF relatifs valides.

**P2-3 — PASS documentaire/statique.** Driver préparé avant le passage, signal
`DEMO_READY`, émission de **120 nouveaux messages** à 4:00 dans un topic neuf,
sorties et quatre checkpoints sous `lake/demonstrations/soutenance/<DEMO_ID>/`.
Les fonctions de production sont réutilisées sans modification. Le jury observe
`DEMO_PROGRESS`, nouveaux offsets, compteur et échantillon Silver ; les captures
et lectures batch sont réservées au repli annoncé. La séquence reste exactement
**600 secondes**, dont les deux dernières minutes pour les questions.

Validation des commandes : **trois blocs PowerShell sans erreur de parsing**,
**deux blocs Python** parsés et **sept appels aux API existantes** contrôlés
(imports, arguments et mots-clés), sans lancer Spark. Les aides du producteur et
des outils Kafka topics/get-offsets ont été exécutées dans les conteneurs
existants ; options documentées présentes. Les outils Kafka renvoient normalement
**1 pour --help**, avec l'aide disponible ; le producteur et Compose config
renvoient 0. Aucun topic/message/checkpoint n'est créé pendant ces contrôles.

Résultats actuels : `docs/final/static-checks.json`, `pdf-checks.json` et
[preuves P2](final/p2-review/). Les sorties d'aide, parsing PowerShell, tests et
inspection du PDF y sont conservées. Le contrôle final de préservation porte
toujours sur les 140 entrées originales et garde des comparaisons binaires strictes.

Limites maintenues : le nouveau déroulé live est **préparé et contrôlé statiquement,
pas exécuté ici** ; Gold reste conditionné à l'avancement du watermark. Les
identifiants de scheduler Partie 3 ne sont pas disponibles dans la capture
historique et sont désormais fournis par la nouvelle validation ci-dessous. Historique lake Jalon 1 absent ; reprise contrôlée et garanties
exactly-once bornées au scénario déjà documenté. Aucun pipeline ni reprise de
120 s relancé, volume/checkpoint modifié, AGENTS.md, commit, push, PR ou merge créé.

## Complément P2-2 — vrais stages du scheduler : PASS

Recherche préalable : les deux captures Partie 3 et les sorties sauvegardées
du notebook 03 ne contiennent pas les identifiants scheduler. Aucun event log
Partie 3 conservé dans le dépôt ou les emplacements du driver ; journalisation
non activée dans la configuration d'origine. `mc ls --recursive
local/lake/bronze/history/` ne renvoie aucun historique ; seul le référentiel
restaurants local est disponible. Les autres captures sont préservées.

**Nouvelle validation du 30/12/2026**, distincte des anciens résultats et des
Phases 3/4 : run `b6d724f4862142b29db161888892e484`, application
`app-20261230015914-0004`, Spark 3.5.3 sur le master et les deux workers existants.
Le [script isolé](../notebooks/validate_part3_scheduler.py) utilise le producteur
file d'origine (`--n 50000 --seed 2026 --days 30`), puis exécute les quatre
affectations AST originales du notebook 03 : `delivered`, `restaurants_ref`,
`enriched`, `ca_cat_city`. Une seule action `collect()` sur cette requête ; aucun
benchmark, écriture Silver historique ni traitement streaming.
Entrées uniquement sous `s3a://lake/validation/part3-scheduler/<run>/inputs/` ;
sorties de contrôle et event log dans le dossier de résultats dédié.

Commandes exactes du run concluant et de capture (chaque relance requiert un
nouvel UUID ; aucune preuve existante ne doit être écrasée) :

```powershell
docker compose exec -T -w /workspace/notebooks jupyter python -u validate_part3_scheduler.py --run-id b6d724f4862142b29db161888892e484 --ui-seconds 1200
# Second terminal, après READY_FOR_UI_CAPTURE :
python scripts/capture_part3_scheduler.py b6d724f4862142b29db161888892e484
docker compose exec -T jupyter touch /workspace/notebooks/results/part3-scheduler/b6d724f4862142b29db161888892e484/STOP
```

Résultats : **50 000 événements**, 950 doublons tous statuts, 15 808 événements
DELIVERED et **15 511 livraisons uniques jointes**, **28 groupes**. Ces nombres
sont ceux du nouveau jeu ; ils ne remplacent pas les résultats historiques.
**Six jobs réussis, une requête SQL (0), six stages scheduler terminés :
0, 1, 3, 6, 9, 13** ; huit entrées `SKIPPED` (2, 4, 5, 7, 8, 10, 11, 12).
Le job 5 comporte le stage 13 terminé et les dépendances 10–12 skipped.
Les événements `SparkListenerJobStart` associent tous les jobs au même
`spark.sql.execution.id = 0` et groupe `P3-SCHEDULER-<run>`.

Preuves authentiques, sans modification du DOM/CSS de Spark UI :

- [Job 5, lien SQL 0, tableau Stage Id et description Partie 3](screenshots/part3-scheduler/b6d724f4862142b29db161888892e484/job-stages.png).
- [Table des six stages terminés et huit skipped](screenshots/part3-scheduler/b6d724f4862142b29db161888892e484/scheduler-stages.png).
- [Requête SQL 0 et son DAG](screenshots/part3-scheduler/b6d724f4862142b29db161888892e484/sql-workload.png).
- [Manifest des captures et hashes](screenshots/part3-scheduler/b6d724f4862142b29db161888892e484/manifest.json),
  [résultats/API/event log](../notebooks/results/part3-scheduler/b6d724f4862142b29db161888892e484/).

Une première tentative (`a3248049…`) avait exécuté la requête mais échoué dans
le harness après `collect()` : `SparkContext.clearJobGroup` n'existe pas en
PySpark. Ses entrées et son event log restent conservés ; le script utilise
désormais `setLocalProperty(..., None)`. Ce premier essai n'est pas présenté
comme un PASS. Le driver du run concluant est arrêté proprement après capture.

Rapport reconstruit : **10 pages A4, couverture incluse**, 12 images réparties
dans les dix figures, 30 faits liés aux JSON et 25 liens PDF relatifs. La page 5
montre le stage scheduler 13 et conserve le DAG historique ; `explain(True)`
reste page 4. Les dix pages du PDF ont été rasterisées ; pages **1, 4 et 5**
inspectées : stage/description/tâche, opérateurs DAG et texte lisibles, aucun
débordement utile ; cadrages des captures complètes accessibles par liens.
PDF sans réparation. Le vérificateur portable final passe, **140 entrées
protégées inchangées**, 47 faux positifs CRLF/LF toujours éliminés.
Sortie 0 : **56 liens Markdown**, **25 liens PDF relatifs**, 11 scripts parsés
et 19 jeux d'options contrôlés. Les tests unitaires déjà réussis ne sont pas
répétés ; les deux nouveaux scripts sont parsés et leur scénario est exécuté.
Contrôles détaillés : [bilan du complément](final/p2-2-scheduler/validation.json).

Limite conservée : ce nouveau jeu sert à prouver les stages, pas à régresser
le lake Jalon 1 perdu ni à renouveler les benchmarks. Aucun volume supprimé,
checkpoint modifié, scénario streaming/reprise rejoué ou publication Git.

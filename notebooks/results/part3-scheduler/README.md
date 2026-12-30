# Preuve scheduler Partie 3 — nouvelle validation du 30/12/2026

L'historique Jalon 1 du lake est absent. Le notebook et les captures conservées
ne donnent pas les numéros des stages scheduler. Ces dossiers complètent cette
preuve avec le générateur file d'origine (50 000 événements, seed 2026, 30 jours),
sans remplacer aucun résultat historique ni répéter le streaming/recovery.

- `a32480491da54715849c947f93e96538/` : première tentative, requête terminée
  mais harness en échec après collect : appel `SparkContext.clearJobGroup`
  absent de PySpark. Entrées et event log conservés ; pas de PASS revendiqué.
- `b6d724f4862142b29db161888892e484/` : run concluant, application
  `app-20261230015914-0004`, SQL 0, jobs 0–5. Stages terminés 0, 1, 3, 6, 9, 13 ;
  huit entrées skipped, 28 groupes et 15 511 livraisons uniques jointes.

Les quatre affectations du notebook 03 sont extraites sans changement dans
`original-workload.py`, puis une action `ca_cat_city.collect()` est exécutée.
`orders_history.jsonl`, `restaurants.json`, leurs hashes, la commande du générateur,
`category-city.json`, `explain.txt`, les réponses natives `jobs/stages/sql.json`
et le journal d'événements finalisé permettent de contrôler les résultats.
Les inputs S3 sont sous `lake/validation/part3-scheduler/<UUID>/inputs/`.
`STOP` est uniquement le signal local d'arrêt du driver après capture.

Les captures sont dans `docs/screenshots/part3-scheduler/<UUID>/`, avec HTML,
texte natif, PNG et manifeste de hashes. Le navigateur photographie le vrai
Spark UI en direct ; aucun DOM ni CSS d'exploitation n'est modifié. La page du
job 5 associe SQL 0, groupe P3 et stage 13 ; l'event log confirme la liaison.
Le driver est arrêté proprement, sans suppression d'inputs, de volumes ou de
checkpoints. Ce run n'est ni une régression historique ni un nouveau benchmark.

# Partie 5 — Structured Streaming depuis Kafka

Périmètre : §3.5 du sujet `Projet_EcosystemeBigData2.pdf`, pages PDF 7–8
(pages imprimées 6–7). La Partie 6 n'est pas réalisée ici.

## Implémentation

`notebooks/part5_streaming.py` réutilise `ORDER_SCHEMA` de la Partie 3,
`read_orders` et `parse_orders` des phases approuvées. La source est
`spark.readStream.format("kafka")`, topic `orders`, trois partitions.
`value` devient une chaîne `raw_json`, puis `from_json(raw_json, ORDER_SCHEMA)`
produit notamment `event_time: timestamp`, `amount_mad: double` et
`items_count: integer`. Aucune inférence du schéma d'entrée n'est utilisée.

Trois requêtes sont démarrées en parallèle avec `trigger(processingTime="5 seconds")` :

| Requête | Transformation | Sink / mode | Checkpoint sous `s3a://lake/checkpoints/jalon2/` |
|---|---|---|---|
| `part5_raw_console` | JSON typé et provenance Kafka | console / append | `part5_raw_console/` |
| `part5_bronze_json` | mêmes lignes, aucune suppression | JSON / append, `s3a://lake/bronze/orders_raw/` | `part5_bronze_json/` |
| `part5_city_status` | `groupBy("city", "status").count()` | console / complete | `part5_city_status/` |

Les fichiers Bronze sont des JSON Lines : chaque objet contient le payload original
dans `raw_json`, les colonnes typées et l'identité Kafka `(topic, partition, offset)`.
Cela préserve les champs inconnus et les payloads malformés, même si leur parsing
produit des champs nuls. `nullable=False` dans le schéma ne constitue pas une
validation métier de `from_json`. Aucun filtre, enrichissement ou dédoublonnage
n'est appliqué. Les nombres représentent des **événements par statut**, avec les
doublons éventuels du producteur, et non un total de commandes uniques tous statuts.

Les lecteurs Kafka sont indépendants : leurs batches et offsets ne progressent pas
nécessairement ensemble. Les checkpoints sont distincts et persistants. Pour une
requête déjà exécutée, les offsets du checkpoint priment sur `startingOffsets=earliest`.
Un seul driver doit utiliser ces checkpoints et cette destination Bronze à la fois.
Ne pas changer le topic, le schéma, le plan avec état ou le sink en réutilisant un
checkpoint existant ; préparer un nouvel emplacement explicitement si nécessaire.

## Table infinie et modèle source → transformation → sink

La source Kafka ajoute des lignes à une table d'entrée conceptuellement infinie.
Les transformations DataFrame définissent une table résultat : projection typée
pour le brut, agrégation incrémentale pour les compteurs. `writeStream.start()`
déclenche l'exécution et le sink matérialise la sortie à chaque déclenchement.
Les transformations restent paresseuses avant ce démarrage. L'état des compteurs
est conservé entre les micro-batches ; Spark ne relit pas tout l'historique pour
recalculer chaque compteur.

## Micro-batch et traitement continu

`trigger(processingTime="5 seconds")` lance des micro-batches finis d'offsets Kafka.
Si un batch dure plus de cinq secondes, le suivant commence dès que possible :
l'intervalle n'est pas une garantie de latence. Le coût du démarrage et les trois
lectures indépendantes expliquent des durées initiales plus élevées dans les logs.
Les garanties de reprise dépendent de la source, du checkpoint et du sink.

`trigger(continuous="1 second")` sélectionne le moteur expérimental de traitement
continu ; l'intervalle concerne le checkpoint, pas des micro-batches. Il vise une
latence plus faible avec une garantie at-least-once, mais ne prend pas en charge
ces agrégations avec état. Ce projet utilise donc le moteur micro-batch. Le sink
console sert à observer les résultats ; il n'est pas une preuve d'exactly-once.

## Modes de sortie

| Mode | Ce qui est écrit | Application ici |
|---|---|---|
| append | lignes nouvelles et définitives | brut console et fichiers JSON ; sonde temporelle après finalisation |
| update | lignes modifiées depuis le dernier déclenchement | explication théorique, pas de quatrième requête métier |
| complete | intégralité de la table agrégée à chaque batch | tous les compteurs ville/statut |

Un agrégat susceptible de changer ne peut pas être écrit en append sans condition
de finalisation. Le mode complete conserve tous les groupes ; son watermark ne
permet pas de purger l'état. Ici le nombre de groupes dépend des couples
ville/statut rencontrés ; aucune liste de valeurs métier n'est imposée.

## Watermark et démonstration reproductible

`withWatermark("event_time", "10 minutes")` est appliqué avant les sorties.
Le watermark dépend du maximum d'event time observé, pas de l'horloge murale.
Il progresse entre les batches. Il ne filtre pas à lui seul une projection brute
et ne purge pas l'agrégation ville/statut en complete.

Pour rendre son effet observable sans implémenter la Partie 6,
`validate_part5.py` lance une sonde pédagogique isolée :
`withWatermark(...).groupBy("event_time").count()` en append, sink mémoire.
Le groupement porte sur le timestamp exact, sans fenêtre tumbling/sliding/session,
ni dédoublonnage ou KPI. La mémoire permet d'inspecter les lignes finalisées ;
elle n'est pas un stockage durable. Un deuxième sink JSON conserve tous les
événements de la sonde dans un préfixe de validation distinct du Bronze métier.

Tous les messages de la sonde sont envoyés à la partition 0 d'un topic unique,
avec confirmation de livraison. Chaque étape attend le traitement et l'avancement
du watermark avant l'envoi suivant :

1. `SEED` à 12:00, puis `ADVANCE` à 12:20.
2. Attendre un watermark effectif d'au moins 12:10 et la finalisation de 12:00.
3. Envoyer `LATE_15_MIN` à 12:05 : quinze minutes derrière le maximum observé,
   cinq minutes derrière le watermark actif. Le compteur Spark
   `numRowsDroppedByWatermark` doit augmenter de **1**.
4. Envoyer `WITHIN_5_MIN` à 12:15 : accepté, sans nouveau rejet.
5. Envoyer `FINAL_ADVANCE` à 12:40 : les résultats finalisés contiennent
   exactement 12:00, 12:15 et 12:20. 12:05 est absent. 12:40 reste dans l'état,
   car aucun événement ultérieur ne l'a encore finalisé.
6. Vérifier **5** lignes dans le JSON brut de la sonde, y compris l'événement rejeté
   de l'agrégation. Le rejet concerne cet opérateur avec état, pas Kafka ou Bronze.

Ces timestamps fixes sont des données de test ; ils ne prétendent pas mesurer
quinze minutes d'attente réelle. Un événement retardé de quinze minutes peut
encore être traité si le watermark effectif n'a pas franchi son timestamp.
La démonstration synchronise les étapes pour supprimer cette ambiguïté.

## Preuves et exécution

Les commandes, résultats effectivement observés, captures et limites figurent dans
`jalon2-validation.md`. Les preuves brutes sont sous `notebooks/results/part5/` :
`runtime.txt` (sorties natives JVM console et étapes), `live-progress.json`,
`watermark-progress.json`, `watermark-stages.json`, `watermark-inputs.json`,
`producer.txt` et `validation.json`. Les captures sont des vues navigateur de ces
sorties enregistrées, sans reconstitution des nombres. Le rapport PDF de la
Partie 5 est une annexe autonome ; son intégration au rapport final de dix pages
maximum revient au contributeur suivant. `docs/rapport.tex` et son PDF Jalon 1
sont conservés.

Référence technique : [guide officiel Spark 3.5.3](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html),
sections Programming Model, Output Modes, Triggers, Continuous Processing et
Conditions for watermarking to clean aggregation state.

# Répétition courte du live obligatoire — PASS final

[Résumé JSON](summary.json) ·
[Résultat du run concluant](soutenance-73e03291e950419c991e6cafb7203e38/result.json) ·
[Journal intégral du driver](soutenance-73e03291e950419c991e6cafb7203e38/driver-output.txt).

Le 30/12/2026, commandes Docker et code Python extraits directement du guide
`docs/soutenance-10-min.md`, sans modification des fonctions de production.
Chaque tentative utilise un topic UUID, un référentiel figé, des sorties et
quatre checkpoints sous `lake/demonstrations/soutenance/<DEMO_ID>/`.

| Tentative | Préparation | Résultat |
|---|---:|---|
| `soutenance-d3cffddf89324a53a7777c17f3dd3a2a` | 33,610 s | FAIL : source/Silver observables en 19,015 s, mais sessions/sliding échouent avant arrêt. Lecteurs KPI démarrés sur Silver vide. Le premier statut automatique PASS a été corrigé après lecture des journaux. |
| `soutenance-71d8f8f140ac400cb4f5f96c7c286961` | 32,844 s | FAIL du signal de contrôle : quatre requêtes RUNNING, commits présents, mais `lastProgress > 0` simultané jamais observé. Arrêt manuel, traces/UI conservées. |
| `soutenance-73e03291e950419c991e6cafb7203e38` | **31,984 s** | **PASS** : lecteurs démarrés après le premier Silver, contrôle via `recentProgress`, tous signaux en **31,031 s**. |

Le run final publie 120 nouveaux messages en 6,312 s (offsets Kafka
`0/0/0 → 45/40/35`). Premier batch Spark : 48 entrées à +8,250 s ; compteur
Silver 48 à +10,641 s, cinq IDs du nouveau namespace à +11,984 s.
Ces 48 lignes sont le premier instantané observé, pas le total final.
Les trois lecteurs KPI confirment chacun un batch terminé avec 120 entrées
à +28,875 s ; fichiers Silver listés avant +31,031 s. La marge est de
88,969 s sur les deux minutes. Aucun marqueur CLOCK injecté : Gold append
reste conditionné à l'avancement du watermark.
Lecture seule après arrêt : le checkpoint Silver confirme le batch 3 committé
aux mêmes offsets Kafka `45/40/35`. La version Delta initiale 0 ne contient
aucune action `add` ; aucune fenêtre Gold finalisée n'est revendiquée.

Préparation et live sont mesurés séparément avec `time.monotonic()` ; les UTC
et horodatages de réception stdout sont dans les JSON. La préparation comprend
Compose, santé, référentiel, création du topic, driver prêt et offsets initiaux.
Le listing de préservation précédent et les vérifications après arrêt sont
hors de ces deux durées. Le cluster était déjà healthy, avec deux workers,
aucun autre driver et les dépendances en cache : pas de mesure à froid.

Arrêt final par le signal documenté : 3,313 s supplémentaires, driver sortie 0,
zéro application Spark active. Les quatre checkpoints sont conservés. Aucun
échec de requête avant ou pendant cet arrêt ; un RPC tardif vers
`CoarseGrainedScheduler` déjà fermé est journalisé après le signal d'arrêt.
Les logs sont conservés intégralement, sans suppression de ce message.

Chaque dossier contient `result.json`, `commands.json`, `driver-code.py`,
`driver-output.txt`, `driver-events.jsonl`, listings et résultats Kafka.
Le code exécuté peut être comparé au bloc `$demoCode` du guide. Les inventaires
MinIO avant/après sont identiques pour tous les objets préexistants ; seules
les clés du nouveau préfixe de chaque tentative sont ajoutées. Les 140 fichiers
protégés restent identiques. Aucun volume ni checkpoint existant supprimé ou
réinitialisé, aucune reprise de 120 s, test sans rapport ou publication Git.

Seules les instructions d'amorçage/observation du guide ont changé ; le pipeline
et le producteur sont intacts. La répétition ne qualifie pas de nouvelle panne
ni les fenêtres Gold finales et ne remplace pas la preuve Phase 4.

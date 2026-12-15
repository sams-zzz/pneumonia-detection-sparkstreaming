# Rapport de refactoring : de l'API HTTP à l'inférence ONNX dans le Consumer

Ce document résume **ce qui était faux, ce qui a changé et ce qui reste à vérifier**. Les commandes, la
configuration et la méthode de benchmark sont dans le [README](../README.md) ; la préparation de l'oral est
dans [FICHE-ORAL.md](FICHE-ORAL.md).

## A. Résumé

La version d'origine envoyait les images du Consumer vers un service FastAPI (`/predict`) en Base64 dans du
JSON. Le schéma du cours dit l'inverse : le service ML Python **entraîne et exporte** le modèle, et le
**Consumer le charge au démarrage** pour faire l'inférence lui-même. Le modèle tourne désormais dans la JVM du
Consumer (ONNX Runtime Java), à l'intérieur de la requête Structured Streaming. Il n'y a plus d'API, de réseau
ni de processus Python pendant le streaming.

Autour de ce changement :

- le Producer suit les diapositives (`sc.binaryFiles`, `parallelize().foreachPartition`, `FileUtil.copy`) et
  publie à **cadence fixe** ;
- le Consumer écrit avec `writeStream.format("parquet")` et mesure sans action Spark supplémentaire ;
- les points clés du cours sont implémentés : temps d'événement, watermark, checkpoint, état borné ;
- un **banc de benchmarks** complet fait varier chaque paramètre (lots, intervalle, déclenchement, admission,
  réglages ONNX) et calcule débit, latence et « suit / ne suit pas ».

## B. Problèmes de la version d'origine

| # | Où | Problème | Correction |
|---|---|---|---|
| 1 | `InferenceClient.scala`, `ml-service/app.py` | Inférence par HTTP : Base64 (+33 %), JSON, réseau, second processus | Session ONNX Runtime dans la JVM (`OnnxModel.scala`) |
| 2 | `app.py` | Verrou global autour de `predict` : toutes les partitions passaient par une file Python unique | Une session partagée, appels simultanés, `onnx-threads` réglable |
| 3 | `StreamingJob.processBatch` | `coalesce(1)` avant l'écriture : tout le micro-batch tournait dans **une seule tâche** | Puits Parquet sans `coalesce` : une tâche par partition |
| 4 | `processBatch` | Le Parquet était relu 1 à 2 fois par micro-batch pour compter les statuts | `Dataset.observe` + `StreamingQueryListener` |
| 5 | `inference_ms` | Mesurait HTTP, décodage et modèle ensemble | `preprocess_ms` et `inference_ms` mesurés séparément |
| 6 | `latency_ms` | S'arrêtait avant l'écriture, avec une date de fichier comme départ | T5 − T1 : manifeste du Producer → commit du micro-batch |
| 7 | `FileProducer.run` | `copie + sleep(interval)` : le débit réel était inférieur au débit demandé, et variable | Échéancier `t0 + k × interval`, retard mesuré par lot |
| 8 | Producer | Ordre aléatoire différent à chaque run ; `loop` ne rejouait pas le dataset | Graine 42 par défaut ; `loop` rejoue avec des noms uniques (`c001-…`) |
| 9 | Statuts | Une erreur du service arrêtait toute la requête | `OK` / `REJECTED` / `FAILED` ; réessai image par image |
| 10 | Dashboard | « Débit » = débit d'arrivée choisi par le Producer, pas la capacité | Benchmarks dédiés et onglet Performances |
| 11 | `load-test.*` | Déposait des images sans rien mesurer | `modules/benchmark` (plan, lanceur, analyse, synthèse) |
| 12 | Notebook d'origine | `test/` servait de validation (fuite de données) | Documenté ; `train_model.py train` corrige le découpage (non déployé) |

Points conservés car corrects : source `binaryFile` avec schéma explicite, publication par fichier temporaire
puis renommage, mémoire des fichiers envoyés, vérité terrain dans le nom du fichier (jamais donnée au modèle),
`config.properties` centralisé, options Java 17 pour Spark, tests d'intégration du streaming.

## C. Architecture finale

```
data/chest_xray/test ──(sc.binaryFiles)──> Producer ──(FileUtil.copy + renommage atomique, à cadence fixe)──>
data/incoming ──(readStream binaryFile, maxFilesPerTrigger)──> Consumer :
   validation → décodage → redimensionnement bicubique (portage exact de Pillow) → /255
   → ONNX Runtime (session partagée, groupes de 16) → statut + probabilité
   ──(writeStream parquet + observe)──> output/predictions  ──> Streamlit, train_model.py monitor
                                         └─(relu en flux)──> output/aggregates (fenêtres + watermark)
models/classifier.onnx <──(export vérifié)── service ML Python (hors ligne)
logs/ : producer-batches.csv, producer-manifest.csv (T1), consumer-batches.csv (T2, T5)
```

## D. Fichiers principaux

| Fichier | Rôle et décisions |
|---|---|
| `producer/Producer.scala` | Découverte par `sc.binaryFiles` (clés uniquement), tri + mélange avec graine, publication à cadence fixe, mode boucle, `max-images` |
| `producer/helpers/AtomicCopier.scala` | `FileUtil.copy` vers `.<nom>.tmp`, puis `ATOMIC_MOVE` ; signale `atomic=false` si le système de fichiers ne le permet pas |
| `producer/helpers/BatchLog.scala` | Journal par lot (prévu, début, fin, retard) et manifeste par image (`published_at_ms`) |
| `consumer/StreamingJob.scala` | Requête unique Read → Parse → Transform → Score → Write ; modèle chargé **avant** le démarrage du flux |
| `consumer/BatchInference.scala` | Traitement d'une partition par groupes ; une erreur sur une image ne fait pas échouer les autres |
| `consumer/OnnxModel.scala` | Une session par JVM, métadonnées lues dans le .onnx, prédiction de contrôle au chargement, rechargement si le fichier change |
| `consumer/ImagePreprocessing.scala` | Portage du redimensionnement bicubique de Pillow ; chemin 1 canal pour les radios en niveaux de gris |
| `consumer/MetricsListener.scala` | Une ligne par micro-batch : durées internes de Spark, compteurs observés, heure de commit (T5) |
| `consumer/Aggregations.scala` | Fenêtres de 10 s + watermark de 30 s (mode update) et tableau vérité × prédiction (mode complete) |
| `consumer/ModelBenchmark.scala` | Prétraitement et ONNX seuls, sans Spark : plafond théorique |
| `benchmark/run_benchmark.py`, `analysis.py`, `plan.csv` | Un run = dossiers vierges, chauffe exclue, publication, attente de la fin, calcul des métriques |
| `ml-service/train_model.py`, `pneumonia_ml/onnx_export.py` | Export Keras → ONNX couche par couche, refusé si l'écart dépasse 1e-4 |
| `dashboard/app.py`, `results_reader.py` | Lit uniquement les fichiers validés (`_spark_metadata`) ; onglets Flux, Performances, Benchmarks, Modèle |

## E. Intégration du modèle

- **Contrat** (relevé dans le code d'entraînement) : entrée float32 `[n, 150, 150, 3]` RGB, pixels / 255 ;
  sortie `[n, 1]` = P(PNEUMONIA) ; classes NORMAL = 0, PNEUMONIA = 1 ; PNEUMONIA si p > 0,5.
- **Export** : `train_model.py export` écrit le .onnx (opset 17) avec version, seuil, taille et classes dans
  les métadonnées, puis compare ONNX et Keras sur 32 images de test.
- **Chargement** : au démarrage du Consumer. Une prédiction de contrôle vérifie les formes d'entrée et de sortie.
  Les tenseurs et résultats natifs sont libérés explicitement (`try/finally`).
- **Validation faite ici** : sur 53 images (JPEG gris/couleur, progressif, PNG, palette, RGBA), le
  prétraitement Scala donne **zéro valeur différente** de Pillow. Chaîne complète (Keras → export → vrais JVM
  Producer et Consumer) sur 80 images : écart maximal **1,3e-6**, **100 %** de classes identiques.

## F. Garanties du streaming

- Chaque nouveau fichier est traité une fois en fonctionnement normal : la source fichier le mémorise dans le
  checkpoint.
- La sortie est **sans doublon** : un fichier Parquet n'est visible qu'une fois listé dans `_spark_metadata`,
  c'est-à-dire après validation du micro-batch.
- L'inférence est **au moins une fois** : un micro-batch interrompu est rejoué et ses images sont prédites de
  nouveau. C'est sans conséquence, car le modèle est déterministe et sans effet de bord.
- Testé : redémarrage sans doublon, nouveau fichier après redémarrage, images invalides, modèle introuvable.
- Le checkpoint et le dossier d'entrée vont ensemble : `reset-pipeline` vide les deux (voir README §9).

## G. Méthode de benchmark

Voir README §12 pour le détail. Points essentiels :

- **Variable contrôlée** : le débit d'arrivée (batch-size / interval) ; le Producer mesure le débit réellement
  obtenu.
- **Bornes du chronomètre** : de la première publication au dernier commit. Le démarrage de Spark, le
  chargement du modèle et 10 images de chauffe sont exclus.
- **Latence** : T5 − T1 par image, avec p50, p95, moyenne et maximum.
- **Débit temps réel** : le plus grand débit d'arrivée pour lequel `keeps_up` est vrai sur les 3 répétitions.
  La **capacité** est le débit de la rafale.
- **Reproductibilité** : mêmes images dans le même ordre (graine 42), dossiers neufs par run, configuration et
  environnement enregistrés.
- **Phases** : P1 Producer, P2 déclenchement, P3 admission, P4 réglages ONNX ; un seul paramètre varie à la fois.

## H. Résultats mesurés

| Mesure | Valeur | Conditions |
|---|---|---|
| Modèle fourni sur `test/` (624 images) | exactitude 76,3 %, AUC 0,902, matrice [[96, 138], [10, 380]] | `artifacts/metrics.json`, identique au notebook d'origine |
| Prétraitement d'une radio (~1500 px) | ~24 ms (gris) / ~37 ms (couleur) par image | Conteneur de développement à 2 cœurs |
| Inférence ONNX | ~3,5 ms par image, 1 thread | Même machine, modèle de même architecture (poids aléatoires) |
| Mini-benchmark | 5 img/s suivi ; 36 img/s publiées → 15 img/s traitées (saturé, utilisation 99,9 %) ; rafale ≈ 17 img/s | Même machine, 2 cœurs, modèle de substitution |

**Ces chiffres ne sont pas ceux du projet.** Ils viennent de l'environnement de développement et servent
seulement à valider la méthode. Une conclusion se dégage malgré tout : le prétraitement (décodage et
redimensionnement) coûte nettement plus que le modèle. Les vrais résultats sont à produire sur la machine de
démonstration avec `.\scripts\benchmark.ps1`.

## I. Commandes

Voir README §6 (installation), §9 (lancement en 3 terminaux) et §12 (benchmarks). Ordre conseillé :

```powershell
.\scripts\setup-python.ps1
.\scripts\export-model.ps1          # puis : git add models/classifier.onnx
.\scripts\check-env.ps1
sbt compile test
.\scripts\run-consumer.ps1          # terminal 1
.\scripts\run-dashboard.ps1         # terminal 2
.\scripts\run-producer.ps1          # terminal 3
.\scripts\benchmark.ps1 --quick     # Consumer et Producer arrêtés
.\scripts\benchmark.ps1 --model     # plan complet + modèle seul
```

## J. Risques restants

- **Build réel non exécuté ici.** Maven Central était inaccessible depuis l'environnement de développement.
  Le code a été compilé et testé (38 tests Scala) avec Scala 2.13.16, les jars de Spark **4.0.1** et une
  doublure de l'API Java d'ONNX Runtime adossée à onnxruntime Python. Les API utilisées existent dans
  Spark 3.5.0 et ONNX Runtime Java 1.19.2, mais `sbt compile test` sur votre machine reste la vérification de
  référence.
- **Windows non testé ici.** Il faut winutils et `hadoop.dll` (Hadoop 3.3.x) ainsi que le Visual C++
  Redistributable. Le Producer vérifie que le renommage est atomique et l'indique dans le manifeste.
- **Vrai modèle et vrai dataset.** `test_real_dataset.py` (ignoré ici) compare Keras et ONNX sur de vraies
  radiographies. À lancer après l'export.
- **Décodage JPEG** : ImageIO (Java) et libjpeg-turbo (Pillow) ont donné des pixels identiques sur les fichiers
  testés. Une différence de ±1 reste possible sur des JPEG atypiques. **Contrôle sur les vraies données** :
  diffuser les 624 images de `test/` (configuration par défaut), puis lancer `train_model.py monitor`. La
  matrice `streaming_evaluation.matrix` doit être identique à celle de `train_model.py evaluate`
  ([[96, 138], [10, 380]] pour le modèle fourni). C'est la preuve que prétraitement Scala + ONNX = Pillow + Keras
  sur les vraies radiographies.
- **Plan de benchmark** : les débits de P2 et P3 (40 et 80 img/s) sont à recentrer autour du débit maximal
  mesuré en P1 sur votre machine.
- **Modèle** : le rappel NORMAL est de 41 % (beaucoup de faux positifs). C'est une limite du modèle fourni, pas
  du pipeline ; le modèle ré-entraîné n'est pas déployé.

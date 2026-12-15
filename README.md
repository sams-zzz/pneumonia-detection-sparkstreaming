# Détection de pneumonie en streaming — Spark Structured Streaming + ONNX + Streamlit

> ⚠️ **Projet pédagogique.** Ce n'est pas un dispositif médical. Les prédictions ne doivent jamais servir à
> poser ou orienter un diagnostic.

## 1. Contexte et objectif

Le projet simule l'arrivée en continu de radiographies thoraciques, les classe en **NORMAL** ou **PNEUMONIA**
au fil de l'eau, et **mesure le débit réel (images/s) et la latence** du pipeline complet.

1. Un **service ML** (Python, Keras), **hors ligne** : il entraîne et évalue le modèle sur le dataset étiqueté,
   puis l'**exporte au format ONNX** (`models/classifier.onnx`). Après le streaming, il relit les résultats
   pour mesurer la justesse sur le flux.
2. Un **Producer** (Scala, Spark Core) publie les images du dataset par lots, à **cadence fixe**.
3. Un **Consumer** (Scala, Spark Structured Streaming) détecte chaque nouveau fichier, le valide, le prépare,
   **charge le modèle ONNX et fait lui-même la prédiction** (ONNX Runtime, dans la JVM), puis écrit le résultat
   avec `writeStream.format("parquet")`. Il calcule aussi des agrégations en temps réel (fenêtres + watermark).
4. Un **tableau de bord Streamlit** affiche résultats, performances et benchmarks, sans refaire aucun calcul.
5. Des **benchmarks** font varier taille des lots, intervalle, déclenchement, admission et réglages du modèle.

Aucun service n'est appelé pendant le streaming : pas d'API, pas de réseau. Le seul lien entre Python et Scala
est le fichier `.onnx` (et, dans l'autre sens, les fichiers de `output/`).

## 2. Architecture

```mermaid
flowchart LR
  SRC[("data/chest_xray/test<br/>(source)")]
  P["Producer<br/>Scala · Spark Core"]
  DEST[("data/incoming<br/>(dest/ surveillé)")]
  C["Consumer<br/>Scala · Structured Streaming<br/>+ ONNX Runtime"]
  OUT[("output/<br/>predictions (Parquet)<br/>aggregates (CSV)")]
  ML["Service ML<br/>Python (hors ligne)"]
  M{{"models/classifier.onnx"}}
  ST["Streamlit"]
  CK[("checkpoint/consumer")]
  LOGS[("logs/ : métriques<br/>+ manifeste")]

  SRC -->|"① lecture (sc.binaryFiles)"| P
  P -->|"② écriture par lots (FileUtil.copy + renommage atomique)"| DEST
  DEST -->|"③ nouveau fichier"| C
  C -->|"④ écriture des résultats"| OUT
  OUT -->|"⑤ lecture (monitor)"| ML
  ML -->|"⑥ export du modèle"| M
  M -->|"⑦ chargement du modèle (au démarrage)"| C
  OUT -->|"⑧ visualisation"| ST
  C <--> CK
  P --> LOGS
  C --> LOGS
  LOGS --> ST
```

Les numéros ① à ⑧ sont ceux du schéma du cours.

| Flèche | Signification | Code |
|---|---|---|
| ① ② | Le Producer découvre les images avec `sc.binaryFiles`, puis les **publie** par lots avec `sc.parallelize(...).foreachPartition` et `FileUtil.copy` de Hadoop, suivi d'un renommage atomique. | `producer/Producer.scala`, `helpers/AtomicCopier.scala` |
| ③ | Le Consumer **surveille** `data/incoming` (`readStream.format("binaryFile")`) : chaque nouveau fichier est traité une seule fois (checkpoint). | `consumer/StreamingJob.scala` |
| ④ | Le Consumer **écrit** une ligne par fichier avec `writeStream.format("parquet").start("output/predictions")`, et les agrégations dans `output/aggregates`. | `StreamingJob.start`, `Aggregations.scala` |
| ⑤ | Le service ML **lit** les résultats et mesure la justesse sur le flux (`monitor`). | `train_model.py monitor` |
| ⑥ | Le service ML **exporte** le modèle Keras en ONNX, après avoir vérifié que les deux donnent les mêmes probabilités. | `train_model.py export`, `pneumonia_ml/onnx_export.py` |
| ⑦ | Le Consumer **charge** le modèle ONNX au démarrage (et le recharge si un nouvel export apparaît). | `consumer/OnnxModel.scala` |
| ⑧ | Streamlit **lit** `output/` et `logs/`. Il n'a aucun lien direct avec Spark. | `modules/dashboard/app.py` |

### Le Consumer en détail : les 5 étapes du sujet, dans une seule requête

| Étape du sujet | Implémentation | Où ça s'exécute |
|---|---|---|
| 1. Read | `spark.readStream.format("binaryFile").option("maxFilesPerTrigger", …)` | Spark (découverte des nouveaux fichiers) |
| 2. Parse | `Dataset[IncomingFile]` : chemin, date, taille, octets | Tâches Spark |
| 3. Transform | validation (extension, taille, signature), décodage, conversion RGB, redimensionnement bicubique 150×150, /255 | Tâches Spark, `mapPartitions` (`ImageValidation`, `ImagePreprocessing`) |
| 4. Score / Predict | une session ONNX par JVM, partagée par les tâches ; prédiction par groupes de 16 images | Tâches Spark (`BatchInference`, `OnnxModel`) |
| 5. Write | `writeStream.format("parquet")` + `observe()` (compteurs) + `StreamingQueryListener` (métriques) | Spark |

Les partitions d'un micro-batch sont traitées **en parallèle** (une tâche par cœur en `local[*]`) : il n'y a pas
de goulot d'étranglement unique.

### Chronologie d'une image (sert à mesurer la latence)

| Instant | Événement | Où c'est enregistré |
|---|---|---|
| T1 | le fichier devient visible dans `data/incoming` | manifeste du Producer (`logs/producer-manifest.csv`, `published_at_ms`) |
| T2 | le micro-batch qui le prend démarre | `logs/consumer-batches.csv` (`trigger_start_ms`) |
| T3 → T4 | prétraitement puis inférence | Parquet (`processing_started_at`, `processed_at`, `preprocess_ms`, `inference_ms`) |
| T5 | le micro-batch est écrit **et validé** (checkpoint) | `logs/consumer-batches.csv` (`committed_at_ms`) |

**Latence de bout en bout = T5 − T1.** Au-dessus de T1, le Producer travaille à son rythme ; à partir de T2,
tout se passe dans un micro-batch, de façon synchrone, jusqu'au commit (T5).

**Le point délicat : préparer les images exactement comme à l'entraînement.** Le modèle a appris sur des images
préparées par Pillow (Python). En streaming, c'est le Consumer Scala qui les prépare (`ImagePreprocessing.scala`) :
il reproduit Pillow **à l'identique** (algorithme de redimensionnement porté ligne à ligne). Vérifié par
`PreprocessingParitySpec` (zéro pixel de différence) et de bout en bout : sur une même image, la probabilité du
Consumer (Scala + ONNX) et celle de Keras (Python + Pillow) diffèrent de moins de 2e-6.

## 3. Choix techniques importants

| Sujet | Choix | Raison |
|---|---|---|
| Inférence | Modèle **ONNX** exécuté dans la JVM du Consumer (ONNX Runtime Java 1.19.2) | Architecture du cours : le service ML exporte, le Consumer charge. Pas d'API ni de réseau pendant le streaming. |
| Export Keras → ONNX | Traduction couche par couche (`onnx_export.py`) + vérification numérique | Le CNN n'utilise que Conv2D, MaxPooling2D, Flatten, Dense, Dropout. L'export est **refusé** si ONNX et Keras diffèrent de plus de 1e-4. |
| Métadonnées du modèle | Version, seuil, taille d'image et classes écrits **dans** le .onnx | Une seule source de vérité : le Consumer les lit. |
| Session ONNX | Une par JVM, partagée ; `consumer.onnx-threads` threads par appel (1 par défaut) | ONNX Runtime accepte des appels simultanés sur une session. Avec `local[*]`, N tâches × N threads se disputeraient les cœurs. |
| Prétraitement en Scala | Portage exact de Pillow ; un seul canal redimensionné pour une image en niveaux de gris | Pas de *training/serving skew*. Le raccourci niveaux de gris donne le même résultat au bit près, ~35 % plus vite. |
| Écriture | `writeStream.format("parquet")` (puits fichier de Spark) | Demandé par le sujet. Les fichiers ne sont enregistrés dans `_spark_metadata` qu'une fois le micro-batch validé : un rejeu ne crée pas de doublon. |
| Métriques | `Dataset.observe` + `StreamingQueryListener` | Aucune action Spark supplémentaire : mesurer ne ralentit pas le pipeline (l'ancienne version relisait le Parquet deux fois par micro-batch). |
| Agrégations | Fenêtres de 10 s sur l'heure d'arrivée + watermark de 30 s ; tableau vérité × prédiction | Points clés du cours (temps d'événement, watermark, état borné). Calculées en relisant `output/` comme un flux : le modèle n'est pas rappelé. |
| Producer | `sc.binaryFiles`, `parallelize().foreachPartition`, `FileUtil.copy`, cadence fixe | Exactement le sujet, et un débit d'arrivée contrôlé (batch-size / interval) pour les benchmarks. |
| Publication atomique | Copie vers `.<nom>.tmp` dans le même dossier, puis renommage `ATOMIC_MOVE` | Spark ignore les fichiers commençant par `.` et ne voit le fichier qu'une fois complet. |
| Nommage | `test__PNEUMONIA__person1_virus_6.jpeg` (`c001-…` en mode boucle) | Garde la vérité terrain pour mesurer la justesse ; le label n'est **jamais** donné au modèle. |
| Statuts | `OK` / `REJECTED` (fichier inexploitable) / `FAILED` (erreur du modèle) | Aucune image ne disparaît : chaque fichier a une ligne, et les erreurs sont comptées. |

## 4. Arborescence

```
pneumonia-detection-sparkstreaming/
├── config.properties            ← configuration centralisée (tous les composants)
├── build.sbt                    ← projet racine + 4 modules
├── project/BuildSettings.scala  ← versions (Spark 3.5.0, ONNX Runtime 1.19.2), options JVM Java 17
├── modules/
│   ├── common/                  ← PipelineConfig, CsvLog, FileUtils, ImageNaming, WindowsSupport
│   ├── producer/                ← FileProducer, ProducerConfig, AtomicCopier, BatchLog/ManifestLog, SentFilesState
│   ├── consumer/                ← StreamingJob, BatchInference, OnnxModel, ImagePreprocessing, ImageValidation,
│   │                              MetricsListener, Aggregations, ModelBenchmark, Records
│   ├── benchmark/               ← plan.csv, run_benchmark.py, analysis.py, WriteLauncher.scala, tests/
│   ├── ml-service/              ← train_model.py, pneumonia_ml/, notebooks/training.ipynb, tests/
│   └── dashboard/               ← app.py (Streamlit), results_reader.py, tests/
├── models/classifier.keras      ← modèle Keras (non versionné, fourni à part)
├── models/classifier.onnx       ← modèle exporté, chargé par le Consumer (versionné : livrable)
├── artifacts/                   ← métriques, matrices de confusion, rapports d'export et de streaming
├── benchmark/results/           ← résultats des benchmarks (versionnés) ; benchmark/runs/ = données brutes
├── data/chest_xray/             ← dataset original (non versionné, jamais modifié)
├── data/incoming/               ← répertoire surveillé (publié par le Producer)
├── output/predictions/          ← résultats Parquet du Consumer (+ _spark_metadata)
├── output/aggregates/           ← window_counts.csv, stats_by_label.csv
├── checkpoint/                  ← checkpoint Structured Streaming (consumer/) et mémoire du Producer (producer/)
├── logs/                        ← producer-batches.csv, producer-manifest.csv, consumer-batches.csv
└── scripts/                     ← .ps1 (Windows) et .sh (macOS/Linux)
```

## 5. Prérequis

| Outil | Version | Vérification |
|---|---|---|
| JDK | **17** (ex. Eclipse Temurin 17) | `java -version` |
| sbt | 2.0.0 (fixé par `project/build.properties` ; tout lanceur sbt récent le télécharge) | `sbt --version` |
| Python | **3.12** ou 3.11 (TensorFlow n'est pas disponible pour toutes les plateformes en 3.13+) | `py -3.12 --version` |
| Windows uniquement | `winutils.exe` + `hadoop.dll` pour **Hadoop 3.3.x**, Visual C++ Redistributable x64 (ONNX Runtime) | `.\scripts\check-env.ps1` |

**winutils (obligatoire sous Windows).** Spark écrit le checkpoint et les fichiers Parquet via Hadoop, qui a
besoin de ces binaires natifs sous Windows.
1. Récupérez `winutils.exe` et `hadoop.dll` compilés pour Hadoop 3.3.x (par exemple dans le dépôt GitHub
   `cdarlint/winutils`, dossier `hadoop-3.3.5/bin`), copiez-les dans `C:\hadoop\bin`.
2. Dans PowerShell :
   ```powershell
   [Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
   [Environment]::SetEnvironmentVariable("Path", $env:Path + ";C:\hadoop\bin", "User")
   ```
3. Rouvrez le terminal. Le Producer et le Consumer vérifient ce point au démarrage.

## 6. Installation

Depuis la **racine du projet** (PowerShell sous Windows ; remplacer `.ps1` par `.sh` sous macOS/Linux).

```powershell
# 1. Environnement Python (.venv : TensorFlow, ONNX, Streamlit, pandas…)
.\scripts\setup-python.ps1
# Si PowerShell refuse les scripts : Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

# 2. Modèle Keras : placer le classifieur fourni dans models\classifier.keras
#    (le fichier "classifier.zip" fourni EST un .keras : il suffit de le renommer)

# 3. Dataset : le copier dans data\chest_xray, ou indiquer son chemin dans config.properties

# 4. Exporter le modèle au format ONNX (models\classifier.onnx, chargé par le Consumer)
.\scripts\export-model.ps1
#    puis le versionner (livrable "fichier du modèle exporté") : git add models/classifier.onnx

# 5. Vérifier l'environnement, puis compiler et tester (sbt télécharge Spark et ONNX Runtime pour Java)
.\scripts\check-env.ps1
sbt compile test
```

## 7. Configuration (`config.properties`)

Tous les composants lisent ce fichier. Un chemin **relatif** est relatif à la racine du projet. Dans un fichier
`.properties`, `\` est un caractère d'échappement : écrivez `C:/Users/...` (les programmes détectent l'erreur).
Toute clé peut être surchargée en ligne de commande : `.\scripts\run-producer.ps1 producer.batch-size=10`.

| Clé | Rôle | Défaut |
|---|---|---|
| `producer.source-dir` | Images diffusées par le Producer | `data/chest_xray/test` |
| `pipeline.incoming-dir` | Répertoire surveillé (dest/) | `data/incoming` |
| `pipeline.output-dir` / `pipeline.aggregates-dir` | Résultats Parquet / agrégations CSV | `output/predictions` / `output/aggregates` |
| `producer.batch-size` / `producer.interval-ms` | Images par lot / période entre le début de deux lots (débit = batch-size / interval) | `10` / `1000` |
| `producer.recursive` / `producer.loop` | Parcourir les sous-dossiers / rejouer le dataset en boucle | `true` / `false` |
| `producer.max-images` | Images publiées au maximum pendant le run (-1 = illimité) | `-1` |
| `producer.shuffle` / `producer.shuffle-seed` | Ordre aléatoire reproductible | `true` / `42` |
| `consumer.trigger-interval-ms` | Intervalle de déclenchement des micro-batches (objectif, pas une garantie) | `2000` |
| `consumer.max-files-per-trigger` | Limite d'admission par micro-batch | `200` |
| `consumer.inference-batch-size` / `consumer.onnx-threads` | Images par appel ONNX / threads ONNX par appel (0 = défaut) | `16` / `1` |
| `consumer.aggregations`, `consumer.window-duration`, `consumer.watermark` | Agrégations en temps réel | `true`, `10 seconds`, `30 seconds` |
| `consumer.checkpoint-dir` | Checkpoint du streaming (ne pas supprimer entre deux runs) | `checkpoint/consumer` |
| `pipeline.model-path` / `pipeline.onnx-model-path` | Modèle Keras (service ML) / modèle ONNX (Consumer) | `models/classifier.keras` / `.onnx` |
| `ml.threshold` / `ml.image-size` / `ml.min-image-side` | Seuil, taille d'entrée (écrits dans le .onnx), côté minimal | `0.5` / `150` / `100` |

## 8. Le modèle : audit, évaluation, export, ré-entraînement

Le notebook `modules/ml-service/notebooks/training.ipynb` déroule toutes ces étapes (livrable « notebook
d'entraînement »). En ligne de commande :

```powershell
.\.venv\Scripts\Activate.ps1
python modules\ml-service\train_model.py inspect     # contrat : entrée 150x150x3, sortie sigmoïde, 4,8 M paramètres
python modules\ml-service\train_model.py evaluate    # évalue sur test\ -> artifacts\metrics.json + confusion_matrix.png
python modules\ml-service\train_model.py export      # Keras -> models\classifier.onnx (+ artifacts\export_classifier.json)
python modules\ml-service\train_model.py monitor     # lit output\ -> artifacts\streaming_report.json (--follow : en continu)
```

**Contrat du modèle** (relevé dans le notebook d'origine, vérifié sur le fichier) : entrée RGB 150×150
(bicubique), pixels / 255 ; sortie = P(PNEUMONIA) (sigmoïde) ; classes NORMAL = 0, PNEUMONIA = 1 ; PNEUMONIA si
probabilité **> 0,5**.

**Export ONNX.** Opset 17. Le fichier contient la version (nom + empreinte du .keras), le seuil, la taille et
les classes. L'export compare ONNX et Keras sur 32 images de test ; au-delà de 1e-4, il est annulé. Pour une
vérification complète sur les 624 images, voir la section 5 du notebook.

**Fuite de données dans le notebook d'origine** : `test/` a servi de validation (EarlyStopping), et le « test
final » était `val/` (16 images). `train_model.py train` ré-entraîne la même architecture avec une validation
prise dans `train` + `val` ; `test/` n'est utilisé qu'à la fin. Le ré-entraînement n'est jamais automatique, et
le modèle n'est jamais ré-entraîné sur le flux (les images diffusées viennent de `test/`).

## 9. Lancement (3 terminaux, depuis la racine du projet)

Prérequis : le modèle a été exporté une fois (`.\scripts\export-model.ps1`).

| # | Commande | Ce qu'on doit voir |
|---|---|---|
| 1 | `.\scripts\run-consumer.ps1` | `Modèle ONNX chargé : version classifier-…`, puis `En écoute sur …\data\incoming` |
| 2 | `.\scripts\run-dashboard.ps1` | http://localhost:8501 (onglets Flux en direct, Performances, Benchmarks, Modèle) |
| 3 | `.\scripts\run-producer.ps1` | `Lot #1 : 10 image(s) -> 10 publiée(s)…` puis `Micro-batch 0 : … img/s` côté Consumer |

Variantes : `.\scripts\run-producer.ps1 producer.batch-size=20 producer.interval-ms=250` (80 img/s : au-delà de la capacité, la file d'attente grandit),
`producer.loop=true producer.max-images=2000` (flux long), `--reset` (renvoyer des images déjà envoyées).
Une seule image « en direct », avec le temps de chaque étape (Consumer lancé, Producer inutile) :
`.\scripts\send-image.ps1 data\chest_xray\test\PNEUMONIA\person1_virus_6.jpeg` (environ 2 à 3 s de bout en bout).
L'interface Spark est sur http://localhost:4040. Après la démonstration : `python modules\ml-service\train_model.py monitor`.

**Contrôle sur les vraies données** : avec la configuration par défaut, le Producer diffuse les 624 images de
`test/` une fois. Une fois tout traité, `monitor` affiche `streaming_evaluation.matrix` : elle doit être
**identique** à la matrice de `train_model.py evaluate` (NORMAL [91, 143] / PNEUMONIA [4, 386] pour le modèle
versionné, `classifier-8520b732009e` : vérifié sur la machine de démonstration). Si c'est le cas, le prétraitement Scala + ONNX donne les mêmes classes que Pillow + Keras sur toutes les
radiographies.

**Repartir de zéro** : arrêter Consumer et Producer, puis `.\scripts\reset-pipeline.ps1`. Ce script vide
`data/incoming`, `output/`, `checkpoint/` et `logs/`. Attention : supprimer le **checkpoint** fait retraiter tout
ce qui est dans `data/incoming` ; vider `data/incoming` et `output/` sans le checkpoint est sans effet pour
Spark (il se souvient des fichiers déjà vus). Les deux vont ensemble.

## 10. Format des résultats

**`output/predictions`** (Parquet, une ligne par fichier reçu ; les horodatages sont en UTC) :

| Colonne | Sens |
|---|---|
| `batch_id` | Numéro du micro-batch Spark |
| `file_name`, `file_path`, `file_size_bytes` | Fichier traité (`file_name` = identifiant stable) |
| `received_at`, `processing_started_at`, `processed_at` | Arrivée (date du fichier), début et fin du traitement (avant l'écriture) |
| `latency_ms` | `processed_at - received_at` (approximation ; la latence exacte est calculée avec le manifeste) |
| `preprocess_ms`, `inference_ms` | Décodage + redimensionnement de l'image ; inférence ONNX par image |
| `status`, `error_code`, `error_message` | `OK`, `REJECTED` (`UNSUPPORTED_EXTENSION`, `EMPTY_FILE`, `FILE_TOO_LARGE`, `NOT_AN_IMAGE`, `DECODE_ERROR`, `UNSUPPORTED_FORMAT`, `UNSUPPORTED_COLOR_SPACE`, `IMAGE_TOO_SMALL`) ou `FAILED` (`INFERENCE_ERROR`) |
| `predicted_label`, `pneumonia_probability`, `confidence`, `threshold` | Prédiction |
| `true_label`, `source_split` | Vérité terrain issue du nom de fichier (évaluation uniquement) |
| `image_width`, `image_height`, `model_version` | Traçabilité |

Lire ces résultats : avec Spark, `spark.read.parquet("output/predictions")` ; en Python, `results_reader.load_predictions`
(qui, comme Spark, ne lit que les fichiers listés dans `_spark_metadata`).

**`output/aggregates/window_counts.csv`** : images par fenêtre de 10 s et par catégorie ; **`stats_by_label.csv`** :
vérité × catégorie prédite, confiance et durées moyennes.

**`logs/consumer-batches.csv`** : une ligne par micro-batch — fichiers, OK/REJECTED/FAILED, `trigger_start_ms`,
`committed_at_ms`, durées internes de Spark (`trigger_execution_ms`, `add_batch_ms`, `latest_offset_ms`…), débit.
**`logs/producer-batches.csv`** : une ligne par lot (heure prévue, début, fin, retard). **`logs/producer-manifest.csv`** :
une ligne par image publiée, avec l'heure exacte de publication.

## 11. Garanties de traitement et limites

- **Chaque nouveau fichier est traité une fois en fonctionnement normal.** La source fichier mémorise les fichiers
  vus dans le checkpoint ; au redémarrage, seuls les nouveaux fichiers sont traités.
- **Pas de doublon en sortie.** Le puits Parquet n'enregistre les fichiers d'un micro-batch dans
  `_spark_metadata` qu'une fois le micro-batch validé ; un micro-batch interrompu est rejoué avec le même numéro,
  et ses fichiers orphelins sont ignorés par tous les lecteurs (Spark, Streamlit, benchmark).
- **Inférence au-moins-une-fois.** Lors d'un rejeu, les images du micro-batch sont prédites de nouveau. Sans
  conséquence : le modèle est déterministe et sans effet de bord. Le benchmark compte les doublons éventuels.
- **Aucune image perdue en silence.** Chaque fichier produit une ligne `OK`, `REJECTED` ou `FAILED`. Une erreur
  du modèle sur une image ne fait pas échouer les autres (réessai image par image).
- **Modèle absent ou export invalide.** Au démarrage, le Consumer attend le .onnx (`consumer.model-wait-seconds`).
  Pendant le streaming, un export illisible est ignoré et l'ancien modèle continue.
- **Fichiers modifiés.** Un fichier réécrit sous le même nom n'est pas retraité (la source se base sur le chemin) :
  le Producer ne réécrit jamais un fichier existant, et le mode boucle utilise des noms uniques.
- **Renommage atomique.** Garanti dans un même dossier local (NTFS, APFS, ext4). Sur un partage réseau qui ne le
  permet pas, le Producer le signale (`atomic=false` dans le manifeste).
- **Limites du modèle.** Rappel NORMAL de 39 % sur `test/` : beaucoup de radios normales sont classées PNEUMONIA.
  Une image hors distribution obtient aussi un score : le modèle ne sait pas dire « ce n'est pas une radio ».

## 12. Benchmarks : trouver le débit temps réel (FPS)

```powershell
# arrêter d'abord Consumer et Producer (le benchmark lance les siens, avec des dossiers séparés)
.\scripts\benchmark.ps1 --quick                # vérification rapide : 1 répétition, 100 images max (~10-15 min)
.\scripts\benchmark.ps1 --model-only           # modèle seul, sans Spark (~1 min)
.\scripts\benchmark.ps1 --phase P1 --model     # une phase + modèle seul
.\scripts\benchmark.ps1                        # plan complet : 22 expériences x 3 répétitions (~45 min à 1 h 30 selon la machine)
.\scripts\benchmark.ps1 --rebuild-launcher     # après une modification du code Scala
```

Le premier lancement exécute une fois `sbt benchmark/run`, qui écrit `target/benchmark/java-launch.args` : le
benchmark lance ensuite directement le Consumer et le Producer avec `java @…` (quelques secondes au lieu de ~30 s
avec sbt). Résultats : `benchmark/results/<session>/summary.md` et l'onglet **Benchmarks** de Streamlit.

**Le plan** (`modules/benchmark/plan.csv`, modifiable : chaque colonne contenant un point est une clé de
`config.properties`) :

| Phase | Ce qui varie (le reste est fixe) | Question |
|---|---|---|
| P1 | Producer : batch-size et interval (1 → 40 img/s, ~40 s de mesure chacun), plus une rafale | Quel débit d'arrivée le pipeline suit-il en temps réel ? Quelle est sa capacité maximale ? |
| P2 | Consumer : `trigger-interval-ms` (500 → 5000 ms) à 15 img/s | Coût de l'attente du déclenchement vs surcoût des petits micro-batches |
| P3 | Consumer : `max-files-per-trigger` (50 → 600), en rafale | Effet de la limite d'admission |
| P4 | Consumer : `onnx-threads` et `inference-batch-size`, en rafale | Réglage de l'inférence |

Ajustez les débits de P2 et P3 après P1 : ils doivent encadrer le débit maximal mesuré sur votre machine.

**Déroulement d'un run** : Consumer démarré sur des dossiers vierges → attente qu'il soit prêt (le démarrage de
Spark et le chargement du modèle ne sont **pas** chronométrés) → 10 images de chauffe, exclues → le Producer
publie N images (graine fixe : mêmes images, même ordre à chaque répétition) → attente que toutes soient traitées
(ou délai dépassé) → arrêt et calcul des métriques. Chaque expérience est répétée 3 fois : on lit la moyenne et
l'écart-type, jamais un run isolé.

**Les métriques** (`modules/benchmark/analysis.py`) :

| Métrique | Définition |
|---|---|
| `target_rate` / `achieved_rate` | Débit d'arrivée demandé (batch-size / interval) / obtenu (images publiées / durée de publication) |
| `e2e_fps` | **Débit de bout en bout** : images terminées / (dernier commit − première publication), horloge murale |
| `latency_p50/p95/mean/max_ms` | T5 − T1 : publication → micro-batch écrit et validé |
| `wait_p50_ms` / `process_p50_ms` | T2 − T1 (attente du déclenchement) / T5 − T2 (traitement) |
| `max_backlog` | Nombre maximal d'images publiées mais pas encore terminées |
| `avg_files_per_batch`, `avg_batch_ms` | Taille réelle des micro-batches (≠ batch-size du Producer) et leur durée |
| `avg_preprocess_ms`, `avg_inference_ms` | Coût par image dans les tâches Spark |
| `utilization` | Part du temps où Spark exécute un micro-batch. Un Consumer qui suit le débit attend entre deux déclenchements ; à ~100 %, il enchaîne les micro-batches sans pause : il est saturé |
| `keeps_up` | Oui si `utilization` < 95 %, que la latence médiane du dernier quart des images reste ≤ 1,5 × celle du premier quart + 1 s, et qu'aucune image ne manque. Non défini pour une rafale (test de capacité) |
| Modèle seul (`model_bench.csv`) | Prétraitement et inférence ONNX par image, sans Spark ni fichiers : le plafond théorique |

**Lire les résultats** :
- Le **débit temps réel** est le plus grand débit d'arrivée de P1 pour lequel `keeps_up` est vrai sur toutes les
  répétitions. Au-delà, Spark est saturé (`utilization` ≈ 100 %), la file d'attente grandit et la latence augmente
  tout au long du run (mesuré : 40 img/s publiées, 35,9 img/s traitées, utilisation 100 % → ne suit pas ;
  25 img/s → suit, utilisation 91 %).
- La **capacité maximale** est l'`e2e_fps` de la rafale (P1-R). Le débit temps réel lui est inférieur : il faut
  de la marge pour absorber les variations.
- Le **modèle seul** donne le plafond par cœur. Mesuré sur la machine de démonstration : le prétraitement d'une
  radiographie coûte ~41 ms et l'inférence ONNX ~5 ms (1 thread) ; le décodage/redimensionnement limite donc le
  débit bien avant le modèle.
- Taille des lots ≠ taille des micro-batches : Spark prend, à chaque déclenchement, tout ce qui est arrivé (dans
  la limite de `max-files-per-trigger`). Un déclenchement long donne de gros micro-batches (moins de surcoût,
  mais plus d'attente) : c'est le compromis débit/latence que montre P2.

## 13. Tests

```powershell
sbt test                                                     # Scala : 38 tests
.\.venv\Scripts\python.exe -m pytest modules\ml-service\tests modules\dashboard\tests modules\benchmark\tests
```

| Cas | Où c'est testé |
|---|---|
| Découverte (`sc.binaryFiles`, récursive ou non), copie Hadoop atomique sans .tmp ni .crc, échec de copie, lots 2+2+1, manifeste, max-images, graine, mode boucle, cadence fixe | `producer/.../ProducerSpec.scala` |
| Prétraitement Scala identique à Pillow pixel par pixel | `consumer/.../PreprocessingParitySpec.scala` |
| Codes de rejet, image en échec d'inférence (`FAILED`) sans perte des autres, sortie NaN, ONNX (métadonnées, lot, contrat, rechargement, export corrompu), agrégats | `ConsumerUnitSpec.scala` |
| Vraie requête de streaming : répertoire vide, images valides/invalides, plusieurs micro-batches, numéros de batch, métriques du listener, redémarrage sans doublon, nouveau fichier après redémarrage, fenêtres + watermark, tableau par classe, modèle introuvable | `StreamingJobIntegrationSpec.scala` |
| Export Keras → ONNX, prétraitement Python, configuration | `ml-service/tests/` |
| Lecture du puits Parquet (`_spark_metadata`, compaction, fichiers orphelins ignorés, doublons), latence de bout en bout, Streamlit avec et sans données | `dashboard/tests/test_dashboard.py` |
| Calcul des métriques de benchmark (latences exactes, suivi du débit, images manquantes, doublons, rafale, synthèse) | `benchmark/tests/test_analysis.py` |
| Vrai modèle sur vraies radiographies | `ml-service/tests/test_real_dataset.py` (ignoré sans dataset ni modèle) |

## 14. Dépannage

| Symptôme | Cause | Solution |
|---|---|---|
| `IllegalAccessError … sun.nio.ch.DirectBuffer` | Spark sous Java 17 sans `--add-opens` | Lancez via sbt ou les scripts (options dans `project/BuildSettings.scala`) |
| `HADOOP_HOME and hadoop.home.dir are unset` | winutils absent (Windows) | Section 5 |
| `le chemin 'C:Users…' semble avoir perdu ses antislashs` | `\` simple dans `config.properties` | Écrivez `C:/Users/...` |
| `Modèle ONNX introuvable` | Le modèle n'a pas été exporté | `.\scripts\export-model.ps1` |
| `UnsatisfiedLinkError … onnxruntime` | Visual C++ Redistributable x64 manquant (Windows) | Installez-le, puis relancez |
| `Create a new server? y/n`, ou Consumer et Producer impossibles à lancer ensemble | Deux sbt ouverts sur le même projet (ex. `sbt consumer/run` + `sbt producer/run`) : le premier verrouille le projet | Utilisez `run-consumer` et `run-producer` : sbt ne sert qu'à compiler, chaque application tourne dans son propre processus Java |
| Le Producer n'envoie rien | Images déjà envoyées lors d'un run précédent | `--reset`, ou `producer.loop=true` |
| Aucune nouvelle prédiction après un reset du Producer | Le checkpoint du Consumer a déjà vu ces fichiers | `.\scripts\reset-pipeline.ps1` |
| Benchmark : `sbt introuvable` ou launcher obsolète | `target/benchmark/java-launch.args` à (re)créer | `.\scripts\benchmark.ps1 --rebuild-launcher` |
| Benchmark : run en `ÉCHEC` | Voir `benchmark/runs/<session>/<run>/consumer.log` et `producer.log` | Le run est noté, la session continue |
| Latence qui grimpe pendant un run | Débit d'arrivée > capacité du Consumer | Normal au-delà du débit temps réel : c'est ce que mesure P1 |
| Windows : Producer lent (`copy_ms` élevé dans `logs/producer-batches.csv`) | `hadoop.dll` introuvable : Hadoop lance `winutils` pour chaque fichier copié | Vérifiez que `%HADOOP_HOME%\bin` (avec `hadoop.dll`) est dans le `PATH`, puis rouvrez le terminal |

## 15. Résultats mesurés

| Mesure | Valeur | Source |
|---|---|---|
| Modèle versionné (`classifier-8520b732009e`), 624 images de `test/`, seuil 0,5 | exactitude **76,4 %**, ROC AUC **0,916**, rappel PNEUMONIA **99,0 %**, rappel NORMAL **38,9 %** ; matrice NORMAL [91, 143] / PNEUMONIA [4, 386] | `artifacts/metrics.json` (2026-12-15, Windows 11, TF 2.21). Même architecture que le notebook d'origine (`8afe52285ca0` : 76,3 %, AUC 0,902), autre entraînement. |
| Modèle ré-entraîné (`classifier_retrained.keras`) | test : exactitude 74,7 %, ROC AUC 0,924, rappel PNEUMONIA 99,2 %, rappel NORMAL 33,8 % | `artifacts/metrics_classifier_retrained.json`. Non déployé. |
| Justesse sur le flux | 624 images, 95 NORMAL / 529 PNEUMONIA, 0 rejet, 0 échec : **identique** à l'évaluation hors ligne | Streamlit, `train_model.py monitor` |
| Débit temps réel (P1, trigger 2 s, 200 fichiers max) | **25 img/s** suivis sur 3/3 répétitions (Spark occupé 91 %, latence p95 3,5 s) ; 30 img/s : 1/3 ; 40 img/s : 0/3 | `benchmark/results/20261215-093600/summary.md` (Windows 11, Intel Core Ultra 7 258V, 8 cœurs) |
| Capacité maximale (rafale de 600 images) | **77 img/s** (P1-R), 82 img/s avec 2 threads ONNX (P4) | idem |
| Démonstration : 10 img/s | 9,6 img/s traitées, latence p50 2,2 s / p95 3,2 s, Spark occupé 61 % | idem (P1-C) |

La documentation de révision pour l'oral se trouve dans [docs/FICHE-ORAL.md](docs/FICHE-ORAL.md) ; le bilan du refactoring
(problèmes corrigés, vérifications faites, risques restants) dans [docs/RAPPORT-REFACTORING.md](docs/RAPPORT-REFACTORING.md).

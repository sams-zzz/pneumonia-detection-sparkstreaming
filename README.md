# Détection de pneumonie en streaming — Spark Structured Streaming + Keras + Streamlit

> ⚠️ **Projet pédagogique.** Ce n'est pas un dispositif médical. Les prédictions ne doivent jamais servir à
> poser ou orienter un diagnostic.

## 1. Contexte et objectif

Le projet simule l'arrivée en continu de radiographies thoraciques et les classe automatiquement en
**NORMAL** ou **PNEUMONIA**.

1. Un **Producer** (Scala, Spark Core) dépose les images du dataset par lots, à intervalle régulier.
2. Un **Consumer** (Scala, Spark Structured Streaming) détecte chaque nouveau fichier, le valide, le fait
   classer par le modèle, puis écrit un résultat structuré (Parquet).
3. Un **service ML** (Python, Keras) gère le modèle : audit, évaluation et ré-entraînement éventuel, hors ligne.
   Il expose aussi l'API d'inférence.
4. Un **tableau de bord Streamlit** affiche les résultats du pipeline, sans refaire aucune prédiction.

Le modèle est celui du notebook Kaggle `yahiaag/pneum-detect` (`models/classifier.keras`), réutilisé tel quel.

## 2. Architecture

```mermaid
flowchart LR
  DS[("Dataset étiqueté<br/>chest_xray/train · val · test")]
  subgraph ML["Service ML (Python)"]
    TR["train_model.py<br/>évaluation / entraînement<br/>(hors ligne, une fois)"]
    API["app.py — API FastAPI<br/>/health · /predict"]
  end
  M[("models/classifier.keras<br/>+ artifacts/metrics.json")]
  P["Producer<br/>Scala · Spark Core"]
  IN[("data/incoming<br/>répertoire surveillé")]
  C["Consumer<br/>Scala · Structured Streaming"]
  CK[("checkpoint/consumer")]
  OUT[("output/predictions<br/>Parquet par micro-batch")]
  ST["Streamlit<br/>modules/dashboard"]

  DS -->|"① images étiquetées train/val"| TR
  DS -->|"② images test/ (évaluation)"| TR
  TR -->|"③ export du modèle + métriques"| M
  M -->|"④ chargement au démarrage (une fois)"| API
  DS -->|"⑤ lecture des images à diffuser"| P
  P -->|"⑥ copie atomique par lots"| IN
  IN -->|"⑦ détection des nouveaux fichiers"| C
  C -->|"⑧ POST /predict (octets des images)"| API
  API -->|"⑨ classe + probabilité"| C
  C <-->|"⑩ offsets, fichiers vus, commits"| CK
  C -->|"⑪ résultats structurés"| OUT
  OUT -->|"⑫ lecture périodique"| ST
  M -.->|"métriques hors ligne"| ST
```

| Flèche | Signification |
|---|---|
| ① ② | Le dataset **étiqueté** alimente l'entraînement et l'évaluation. Il est lu, jamais modifié. |
| ③ | `train_model.py` **exporte** le modèle et écrit ses métriques. Cela se fait une fois, pas à chaque image. |
| ④ | L'API **charge** le modèle exporté au démarrage. C'est le transfert « modèle → inférence ». |
| ⑤ ⑥ | Le Producer lit les images et les **copie** par lots dans le répertoire surveillé. |
| ⑦ | Le Consumer **surveille** ce répertoire : chaque nouveau fichier est traité une seule fois. |
| ⑧ ⑨ | Pour chaque micro-batch, le Consumer **envoie** les images à l'API, qui **renvoie** classe et score. |
| ⑩ | Le checkpoint permet la **reprise** sans retraiter ce qui est déjà validé. |
| ⑪ ⑫ | Le Consumer **écrit** dans `output/`, et Streamlit **lit** `output/`. Il n'y a aucun lien direct entre eux. |

**La flèche manquante du schéma du cours.** Le schéma initial montrait « le service ML entraîne et exporte le
modèle » et « le Consumer utilise le modèle », sans flèche entre le **modèle exporté** et le composant qui fait
l'inférence. La flèche la plus probablement attendue est donc **④ : modèle exporté → inférence**. Elle va du
modèle vers l'inférence (le modèle est *chargé*), et non du Consumer vers le service ML.

Deux autres candidates possibles : ① (dataset → service ML) et ⑫ (output → Streamlit). Le commentaire exact du
professeur n'étant pas connu, ce schéma les dessine toutes explicitement.

**Adaptation assumée par rapport au schéma du cours.** Le modèle n'est pas chargé *dans* la JVM du Consumer :
il est chargé par une API Python appelée par le Consumer (flèches ⑧ et ⑨). Le choix est justifié en section 3.

## 3. Choix techniques importants

| Sujet | Choix | Raison |
|---|---|---|
| Source streaming | `binaryFile` avec schéma explicite | En streaming, Spark exige un schéma pour une source de fichiers. `binaryFile` fournit les octets bruts, nécessaires pour reproduire exactement le prétraitement Python. Le format `image` décode lui-même en Java, différemment de Pillow. |
| Inférence | API HTTP Python (FastAPI) | Le prétraitement doit être **identique** à celui de l'entraînement. L'option ONNX dans la JVM imposerait de réécrire en Scala le redimensionnement bicubique de Pillow, qui n'est pas reproductible au pixel près, et la conversion `tf2onnx` d'un modèle Keras 3 est fragile. Ici, une seule fonction Python (`pneumonia_ml/preprocessing.py`) sert à l'entraînement, à l'évaluation et à l'inférence. Un test vérifie l'égalité exacte avec le code du notebook. |
| Appel du modèle | `Dataset.mapPartitions` avec un lot HTTP de 16 images | On reste dans l'API Dataset, sans RDD. Il y a un client HTTP par partition et un appel par lot, et non un appel par image. |
| Écriture | `foreachBatch` → `output/predictions/batch_<id>/` en mode overwrite | Un micro-batch rejoué après une panne **réécrit son propre dossier** : il n'y a pas de doublon. |
| Copie Producer | Copie vers `.<nom>.tmp`, puis renommage `ATOMIC_MOVE` | Spark ignore les fichiers commençant par `.` et ne voit le fichier qu'une fois complet. |
| Nommage | `test__PNEUMONIA__person1_virus_6.jpeg` | Garde la vérité terrain (pour mesurer la justesse dans Streamlit) et évite les collisions de noms. Le label n'est **jamais** envoyé au modèle. |
| Producer + Spark Core | Chaque lot devient `sc.parallelize(tâches).map(copie).collect()` | Les copies se font en parallèle sur les executors, et le driver récupère le résultat de chaque copie. |

## 4. Arborescence

```
SPARK-STREAMING-PNEUMONIA/
├── config.properties            ← configuration centralisée (tous les composants)
├── build.sbt                    ← projet racine + 3 modules
├── project/
│   ├── build.properties         ← sbt 2.0.0
│   └── BuildSettings.scala      ← versions, options JVM Java 17 pour Spark
├── modules/
│   ├── common/                  ← PipelineConfig, FileUtils, ImageNaming, WindowsSupport
│   ├── producer/                ← FileProducer (Producer.scala), ProducerConfig, AtomicCopier, SentFilesState, BatchLog
│   ├── consumer/                ← StreamingJob, BatchInference, InferenceClient, ImageValidation, Records
│   ├── ml-service/              ← app.py (API), train_model.py, pneumonia_ml/ (code partagé), tests/
│   └── dashboard/               ← app.py (Streamlit), results_reader.py, tests/
├── models/classifier.keras      ← modèle exporté (non versionné)
├── artifacts/                   ← métriques, matrices de confusion, rapports
├── data/chest_xray/             ← dataset original (non versionné, jamais modifié)
├── data/incoming/               ← répertoire surveillé (déposé par le Producer)
├── output/predictions/          ← résultats Parquet du Consumer
├── checkpoint/consumer/         ← checkpoint Structured Streaming
├── checkpoint/producer/         ← mémoire des images déjà envoyées
├── logs/                        ← producer-batches.csv, consumer-batches.csv
└── scripts/                     ← .ps1 (Windows) et .sh (macOS/Linux)
```

## 5. Prérequis (Windows)

| Outil | Version | Vérification |
|---|---|---|
| JDK | **17** (ex. Eclipse Temurin 17) | `java -version` |
| sbt | 2.0.0 (fixé par `project/build.properties` ; tout lanceur sbt récent le télécharge) | `sbt --version` |
| Python | **3.12** ou 3.11 (TensorFlow n'est pas disponible pour 3.14) | `py -3.12 --version` |
| Hadoop winutils | `winutils.exe` + `hadoop.dll` pour **Hadoop 3.3.x** | `.\scripts\check-env.ps1` |

**winutils (obligatoire sous Windows).** Spark écrit le checkpoint et les fichiers Parquet via Hadoop, qui a
besoin de ces binaires natifs sous Windows.
1. Récupérez `winutils.exe` et `hadoop.dll` compilés pour Hadoop 3.3.x (par exemple dans le dépôt GitHub
   `cdarlint/winutils`, dossier `hadoop-3.3.5/bin`).
2. Copiez-les dans `C:\hadoop\bin`.
3. Dans PowerShell, exécutez :
   ```powershell
   [Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
   [Environment]::SetEnvironmentVariable("Path", $env:Path + ";C:\hadoop\bin", "User")
   ```
4. Rouvrez le terminal. Le Consumer vérifie ce point au démarrage et affiche un message clair s'il manque.

## 6. Installation

Toutes les commandes se lancent dans **PowerShell**, depuis la **racine du projet**.

```powershell
# 1. Environnement Python (crée .venv et installe TensorFlow, FastAPI, Streamlit…)
.\scripts\setup-python.ps1
# Si PowerShell refuse les scripts : Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

# 2. Modèle : placer le classifieur fourni dans models\classifier.keras
#    (le fichier "classifier.zip" fourni EST un .keras : il suffit de le renommer)
Copy-Item ..\classifier.zip models\classifier.keras

# 3. Dataset : soit le copier dans data\chest_xray, soit indiquer son chemin dans config.properties
# 4. Vérifier l'environnement
.\scripts\check-env.ps1

# 5. Compiler et lancer les tests Scala
sbt compile test
```

## 7. Configuration des chemins (`config.properties`)

Tous les composants lisent ce fichier. Un chemin **relatif** est relatif au dossier du fichier, c'est-à-dire la
racine du projet.

```properties
# Dataset ailleurs sur le disque : utiliser des / (ou doubler les \\)
pipeline.dataset-dir=C:/Users/moi/datasets/chest_xray
producer.source-dir=C:/Users/moi/datasets/chest_xray/test
```

> Dans un fichier `.properties`, `\` est un caractère d'échappement : `C:\Users` deviendrait `C:Users`.
> Les programmes détectent ce cas et s'arrêtent avec un message explicite.

| Clé | Rôle | Défaut |
|---|---|---|
| `pipeline.dataset-dir` | Racine du dataset (train/val/test) | `data/chest_xray` |
| `producer.source-dir` | Images diffusées par le Producer | `data/chest_xray/test` |
| `pipeline.incoming-dir` | Répertoire surveillé | `data/incoming` |
| `pipeline.output-dir` | Résultats Parquet | `output/predictions` |
| `consumer.checkpoint-dir` | Checkpoint du streaming | `checkpoint/consumer` |
| `pipeline.model-path` | Modèle exporté | `models/classifier.keras` |
| `producer.batch-size` / `producer.interval-ms` | Taille des lots / pause entre lots | `5` / `3000` |
| `producer.mode` | `once` (tout envoyer puis s'arrêter) ou `loop` (puis surveiller la source) | `once` |
| `consumer.trigger-interval-ms` / `consumer.max-files-per-trigger` | Rythme du Consumer | `5000` / `50` |
| `ml.service-url` | URL de l'API appelée par le Consumer | `http://127.0.0.1:8000` |
| `ml.threshold` | Seuil de décision (contrat du modèle) | `0.5` |

On peut surcharger une valeur sans modifier le fichier :
`.\scripts\run-producer.ps1 producer.batch-size=10`.

## 8. Le modèle : audit, évaluation, ré-entraînement

```powershell
.\.venv\Scripts\Activate.ps1
python modules\ml-service\train_model.py inspect     # contrat : entrée 150x150x3, sortie sigmoïde, 4,8 M paramètres
python modules\ml-service\train_model.py evaluate    # évalue sur test\ -> artifacts\metrics.json + confusion_matrix.png
```

**Contrat du modèle** (relevé dans le notebook, puis vérifié sur le fichier) :
- Entrée : image RGB redimensionnée en 150×150 (bicubique), pixels divisés par 255.
- Sortie : une probabilité sigmoïde = P(PNEUMONIA).
- Classes : NORMAL = 0, PNEUMONIA = 1. La classe PNEUMONIA est prédite si la probabilité est **> 0,5**.

**Fuite de données dans le notebook d'origine** :
- Le dossier `test/` (624 images) a servi de **validation** pendant l'entraînement : l'EarlyStopping et
  `restore_best_weights` ont choisi le modèle sur ce jeu. Les métriques de test d'origine sont donc optimistes.
- Le « test final » du notebook était le dossier `val/`, qui ne contient que 16 images.

Ré-entraînement corrigé (optionnel, il ne s'exécute jamais automatiquement) :

```powershell
python modules\ml-service\train_model.py train --output models\classifier_retrained.keras
```

Ce ré-entraînement garde la même architecture et le même prétraitement. Il change seulement le protocole :
- validation : 15 % stratifiés pris dans `train` + `val` ;
- pondération des classes ;
- `test/` utilisé une seule fois, à la fin.

Pour utiliser le nouveau modèle, modifiez `pipeline.model-path` dans `config.properties`, puis relancez
`evaluate` et l'API.

## 9. Lancement (4 terminaux PowerShell, dans cet ordre, depuis la racine du projet)

| # | Commande | Ce qu'on doit voir |
|---|---|---|
| 1 | `.\scripts\run-ml-service.ps1` | `Modèle classifier-… chargé`, puis `Uvicorn running on http://127.0.0.1:8000` |
| 2 | `.\scripts\run-consumer.ps1` | `Service ML prêt`, puis `En écoute sur …\data\incoming` |
| 3 | `.\scripts\run-producer.ps1` | `Lot #1 : 5 image(s) -> 5 copiée(s)…` |
| 4 | `.\scripts\run-dashboard.ps1` | Le navigateur s'ouvre sur http://localhost:8501 |

L'API est documentée et testable à la main sur http://127.0.0.1:8000/docs (endpoint `/predict/file`).
L'interface Spark est disponible sur http://localhost:4040.

Pour une nouvelle démonstration à partir de zéro :
1. Arrêtez le Consumer et le Producer.
2. Lancez `.\scripts\reset-pipeline.ps1`.

## 10. Format des résultats (`output/predictions/batch_000123/*.parquet`)

| Colonne | Type | Sens |
|---|---|---|
| `batch_id` | long | Numéro du micro-batch Spark |
| `file_name`, `file_path`, `file_size_bytes` | string, string, long | Fichier traité |
| `received_at`, `processed_at` | timestamp | Arrivée dans le répertoire surveillé, fin du traitement |
| `latency_ms`, `inference_ms` | long, double | Latence de bout en bout ; durée moyenne d'inférence par image |
| `status` | string | `OK` ou `REJECTED` |
| `error_code`, `error_message` | string | `UNSUPPORTED_EXTENSION`, `EMPTY_FILE`, `FILE_TOO_LARGE`, `NOT_AN_IMAGE`, `DECODE_ERROR`, `IMAGE_TOO_SMALL`… |
| `predicted_label`, `pneumonia_probability`, `confidence`, `threshold` | string, double… | Prédiction |
| `true_label`, `source_split` | string | Vérité terrain issue du nom de fichier (évaluation uniquement) |
| `image_width`, `image_height`, `model_version` | int, int, string | Traçabilité |

`logs/consumer-batches.csv` et `logs/producer-batches.csv` contiennent une ligne par lot.

## 11. Garanties de traitement et limites

- **Pas de retraitement après redémarrage.** Le checkpoint mémorise les fichiers déjà vus et les micro-batches
  validés.
- **Pas de doublon en sortie.** Un micro-batch interrompu est rejoué avec le **même identifiant** et réécrit
  son dossier `batch_<id>`. Streamlit ne lit que les dossiers complets (présence de `_SUCCESS`).
- **Ce n'est pas de l'« exactly-once » de bout en bout.** Lors d'un rejeu, l'API est rappelée pour les mêmes
  images : les appels au modèle sont *at-least-once*. C'est sans conséquence, car une prédiction n'a pas d'effet
  de bord et le modèle est déterministe.
- **Service ML indisponible.** Le Consumer réessaie 4 fois, avec un délai croissant. Si l'API ne répond
  toujours pas, la requête de streaming s'arrête avec un message clair. Au redémarrage, le micro-batch non
  validé est rejoué : aucune image n'est perdue.
- **Fichiers modifiés.** Un fichier réécrit sous le même nom n'est pas retraité : la source de fichiers Spark
  se base sur le chemin. C'est pourquoi le Producer ne réécrit jamais un fichier existant.
- **Limites du modèle.** Sur le test, le notebook d'origine annonce un rappel NORMAL de 41 % : le modèle
  classe beaucoup de radios normales en PNEUMONIA (données déséquilibrées, pas de pondération des classes).
  Une image hors distribution (photo, bruit) obtient aussi un score, souvent élevé : le modèle ne sait pas
  dire « ce n'est pas une radio ».

## 12. Tests

```powershell
sbt test                                              # Scala : unitaires + intégration Spark (faux service ML)
.\.venv\Scripts\python.exe -m pytest modules\ml-service\tests modules\dashboard\tests
```

| Cas | Où c'est testé |
|---|---|
| Compilation sbt | `sbt compile` |
| Copie par lots, copie atomique, pas de renvoi, limite, ordre reproductible | `producer/src/test/.../ProducerSpec.scala` |
| Détection des nouveaux fichiers, plusieurs micro-batches, images valides, fichiers corrompus et non-images, redémarrage, checkpoint, absence de doublon, répertoire vide | `consumer/src/test/.../StreamingJobIntegrationSpec.scala` |
| Validation (signatures JPEG/PNG), lecture et écriture JSON du client HTTP, service injoignable | `ConsumerUnitSpec.scala` |
| Prétraitement identique au notebook, codes d'erreur, règle du seuil, lecture de config Windows | `ml-service/tests/test_preprocessing_and_settings.py` |
| API avec le vrai modèle : health, lot mixte OK/REJECTED, cohérence avec un appel direct, 413/422, upload | `ml-service/tests/test_api.py` |
| Lecture des résultats (dossiers incomplets ignorés, doublons, CSV partiel), Streamlit avec et sans données | `dashboard/tests/test_dashboard.py` |
| Bout en bout sur vraies radiographies (prédictions sur les deux classes) | Manuel : section 9, puis vérification dans Streamlit |

## 13. Dépannage

| Symptôme | Cause | Solution |
|---|---|---|
| `IllegalAccessError … sun.nio.ch.DirectBuffer` | Spark sous Java 17 sans `--add-opens` | Lancez via `sbt "consumer/run"` (les options sont dans `project/BuildSettings.scala`, avec `fork := true`) |
| `HADOOP_HOME and hadoop.home.dir are unset` / `UnsatisfiedLinkError NativeIO$Windows` | winutils absent | Section 5 |
| `Fichier de configuration introuvable` | Commande lancée hors de la racine | Lancez depuis la racine du projet, ou utilisez `--config` / `PIPELINE_CONFIG` |
| `le chemin 'C:Users…' semble avoir perdu ses antislashs` | `\` simple dans `config.properties` | Écrivez `C:/Users/...` |
| Consumer : `Service ML pas encore prêt` en boucle | API non démarrée, mauvais port, ou modèle introuvable | `run-ml-service.ps1`, puis ouvrez http://127.0.0.1:8000/health (la cause s'affiche en 503) |
| `Could not install TensorFlow` | Python 3.13+ | Utilisez Python 3.12 (`py -3.12`) |
| Le Producer n'envoie rien | Images déjà envoyées lors d'un run précédent | `.\scripts\run-producer.ps1 --reset` |
| Aucune nouvelle prédiction après reset du Producer | Le checkpoint du Consumer a déjà vu ces fichiers | `.\scripts\reset-pipeline.ps1` (remet à zéro **les deux** côtés) |
| Streamlit : « Aucun résultat » | Le Consumer n'a encore rien écrit | Vérifiez les terminaux 2 et 3, et le dossier `output\predictions` |

## 14. Résultats mesurés

| Mesure | Valeur | Source |
|---|---|---|
| Métriques d'origine sur `test/` (624 images) | exactitude 76,3 % ; rappel PNEUMONIA 97,4 % ; rappel NORMAL 41,0 % | `artifacts/metrics_kaggle_original.json` (fourni, non recalculé). Probablement optimiste : `test/` a servi à l'EarlyStopping. |
| Métriques recalculées localement, modèle fourni (`classifier-8afe52285ca0`), 624 images de `test/`, seuil 0,5 | exactitude **76,3 %**, ROC AUC **0,902**, rappel PNEUMONIA **97,4 %**, rappel NORMAL **41,0 %** ; matrice NORMAL [96, 138] / PNEUMONIA [10, 380] | `artifacts/metrics.json`, `artifacts/confusion_matrix.png` (mesuré le 2026-10-17, macOS, TF 2.21). Identique au notebook : cela confirme que le prétraitement est le même. |
| Modèle ré-entraîné avec un protocole corrigé (`classifier_retrained.keras`, arrêt à l'epoch 6, meilleur `val_loss` à l'epoch 3) | validation interne 97,3 % ; **test : exactitude 74,7 %, ROC AUC 0,924, rappel PNEUMONIA 99,2 %, rappel NORMAL 33,8 %** | `artifacts/metrics_classifier_retrained.json`. Il n'est **pas** déployé : il est moins bon au seuil 0,5. L'écart entre validation (97 %) et test (75 %) montre que `test/` ne suit pas la même distribution que `train/`. C'est une limite connue de ce dataset, que la fuite de données du notebook masquait en partie. |
| Effet du seuil (analyse seulement, mesuré sur test) | seuil 0,9 : exactitude 81,9 %, rappel PNEUMONIA 90,3 %, rappel NORMAL 67,9 % | `threshold_analysis` dans `artifacts/metrics.json`. Ne pas choisir le seuil sur le test. |
| Justesse sur le flux | Calculée en direct dans Streamlit sur les images reçues | `output/predictions` |

La documentation de révision pour l'oral se trouve dans [docs/FICHE-ORAL.md](docs/FICHE-ORAL.md).

# Détection de pneumonie en streaming — guide complet du projet

*Les modules expliqués un par un, les changements apportés pour faire tourner le projet sur la machine de démonstration, et les résultats mesurés. Décembre 2026.*

---

## 1. Le projet en une page

Le projet simule l'arrivée en continu de radiographies thoraciques dans un hôpital. Chaque radio est classée **NORMAL** ou **PNEUMONIA** au fil de l'eau, et on mesure **combien d'images par seconde** le système traite et **combien de temps** chaque image attend son résultat.

### La comparaison qui aide à tout comprendre : une cuisine de restaurant

| Dans le projet | Dans la cuisine |
|---|---|
| **Producer** | Le serveur, qui dépose des commandes sur le comptoir à un rythme fixe |
| **`data/incoming`** | Le comptoir |
| **Une image** | Une commande |
| **Consumer (Spark)** | Le chef, qui passe régulièrement ramasser tout ce qui est sur le comptoir |
| **Le modèle ONNX** | Le savoir-faire du chef : regarder une radio et répondre « pneumonie » ou « normal » |
| **`output/predictions`** | Le registre où le chef note chaque plat servi |
| **Dashboard Streamlit** | L'écran en salle qui affiche le registre en direct |
| **Service ML (Python)** | L'école de cuisine où le chef a appris, avant l'ouverture du restaurant |
| **Benchmark** | Un test de charge : jusqu'à combien de commandes par seconde le chef tient-il ? |

Deux notions reviennent partout :

- **Le micro-batch.** Le chef ne prend pas les commandes une par une. Toutes les **2 secondes** (le *trigger*), il ramasse tout ce qui est sur le comptoir, dans la limite de **200** (`max-files-per-trigger`). Ce paquet s'appelle un micro-batch.
- **La paperasse.** À chaque passage, le chef doit d'abord noter où il en est (le *checkpoint*, pour reprendre sans rien oublier après une coupure) et enregistrer le registre. Cela prend **environ 1 seconde**, qu'il y ait 1 commande ou 100. Ensuite, chaque image ne coûte que **15 à 20 ms**. C'est la clé de tous les résultats du benchmark.

### Le circuit d'une image

```
  data/chest_xray/test           data/incoming                output/predictions
  (624 radios du dataset)        (le "comptoir")              (Parquet, 1 ligne par image)
          |                            ^   |                            |
          | 1. lecture                 |   | 3. nouveau fichier          | 5. lecture
          v                            |   v                            v
     +-----------+  2. copie      +----+-------+  4. écriture    +--------------+
     | PRODUCER  | -------------> |  CONSUMER  | --------------> |  DASHBOARD   |
     | Scala     |  par lots,     |  Spark     |                 |  Streamlit   |
     | Spark Core|  rythme fixe   |  Streaming |                 |  (Python)    |
     +-----------+                +-----+------+                 +--------------+
                                        ^
                                        | chargé au démarrage
                                  models/classifier.onnx
                                        ^
                                        | export (hors ligne, avant la démo)
                                  +-----+--------+
                                  |  SERVICE ML  |  entraîne / évalue / exporte
                                  |  Python      |  le modèle Keras
                                  +--------------+
```

Aucune API ni aucun appel réseau pendant le streaming : le seul lien entre Python et Scala est le fichier `classifier.onnx`, et dans l'autre sens les fichiers de `output/`.

---

## 2. Les modules un par un

Le code est rangé dans `modules/`. Les modules Scala (`common`, `producer`, `consumer`, `benchmark`) sont compilés ensemble par **sbt** ; les modules Python (`ml-service`, `dashboard`, et la partie Python de `benchmark`) tournent dans le `.venv`.

### 2.1 `common` (Scala) : la boîte à outils partagée

Utilisé par le Producer et le Consumer, il évite d'écrire deux fois la même chose.

| Fichier | Rôle |
|---|---|
| `PipelineConfig.scala` | Lit `config.properties`. Priorité : arguments `clé=valeur` en ligne de commande, puis le fichier, puis des valeurs par défaut. Les chemins relatifs partent de la racine du projet. |
| `ImageNaming.scala` | Convention de nommage des images déposées : `test__PNEUMONIA__person1_virus_6.jpeg`. Le Producer aplatit les dossiers `NORMAL/` et `PNEUMONIA/` dans un seul dossier ; sans ce nom, on perdrait la vraie classe (et donc la mesure de justesse). La vraie classe n'est **jamais** donnée au modèle. |
| `FileUtils.scala` | Liste les images (jpg, jpeg, png) et ignore les fichiers qui commencent par `.` ou `_` (fichiers temporaires). |
| `CsvLog.scala` | Écrit les journaux CSV (`logs/`) lus par le dashboard et le benchmark, sans jamais laisser un fichier à moitié écrit. |
| `WindowsSupport.scala` | Vérifie au démarrage que `winutils.exe` et `hadoop.dll` sont présents, pour donner un message clair au lieu d'une erreur obscure. |
| `ConsoleLog.scala` | Messages console horodatés. |

### 2.2 `producer` (Scala, Spark Core) : le serveur

Il simule l'arrivée des radios en copiant les images du dataset dans `data/incoming`, **par lots, à rythme fixe**.

- **Découverte** des images avec `sc.binaryFiles` (seuls les chemins sont lus).
- **Copie en parallèle** d'un lot avec `sc.parallelize(...).foreachPartition` et `FileUtil.copy` de Hadoop.
- **Cadence fixe** : le lot n° k part à l'instant t0 + k × `interval-ms`, quelle que soit la durée de la copie. Le **débit d'arrivée** vaut donc `batch-size / interval-ms`. Exemple : 10 images toutes les 1000 ms = 10 img/s. C'est le levier principal du benchmark.

| Fichier | Rôle |
|---|---|
| `Producer.scala` | Le programme principal (`producer.FileProducer`). |
| `config/ProducerConfig.scala` | Les réglages `producer.*` : `batch-size`, `interval-ms`, `recursive`, `loop`, `max-images`, ordre aléatoire avec graine… |
| `helpers/AtomicCopier.scala` | Publication « tout ou rien » : copie vers `.image.jpeg.tmp` (invisible pour Spark), puis renommage instantané en `image.jpeg`. Spark ne lit donc jamais une image à moitié copiée. |
| `helpers/SentFilesState.scala` | Mémoire des images déjà envoyées (`checkpoint/producer/sent-files.txt`) : au redémarrage, elles ne sont pas renvoyées. `--reset` l'efface. |
| `helpers/BatchLog.scala` | Journaux : `logs/producer-batches.csv` (un lot par ligne : heure prévue, retard, durée de copie) et `logs/producer-manifest.csv` (une image par ligne, avec l'heure exacte de publication, qui sert à mesurer la latence). |
| `helpers/FileBatcher.scala` | Découpe la liste d'images en lots de taille fixe (y compris en mode boucle infinie). |

### 2.3 `consumer` (Scala, Spark Structured Streaming) : le chef

Le cœur du projet. Il surveille `data/incoming`, et à chaque micro-batch applique les **5 étapes du sujet** :

| Étape | Ce qui se passe | Fichier |
|---|---|---|
| 1. Read | `spark.readStream.format("binaryFile")` : seulement les nouveaux fichiers, grâce au checkpoint | `StreamingJob.scala` |
| 2. Parse | Chaque fichier devient une ligne : chemin, date, taille, octets | `Records.scala` |
| 3. Transform | Validation (extension, taille, signature binaire), puis décodage, conversion RGB et redimensionnement 150 × 150 | `ImageValidation.scala`, `ImagePreprocessing.scala` |
| 4. Predict | Le modèle ONNX, chargé une fois au démarrage, prédit par groupes de 16 images | `OnnxModel.scala`, `BatchInference.scala` |
| 5. Write | `writeStream.format("parquet")` : une ligne par image dans `output/predictions` | `StreamingJob.scala` |

Points importants :

- **Aucune image ne disparaît.** Chaque fichier produit exactement une ligne : `OK` (prédiction), `REJECTED` (fichier inexploitable, avec un code d'erreur) ou `FAILED` (le modèle a échoué sur cette image).
- **Le prétraitement Scala est identique à celui de Python (Pillow)**, pixel par pixel. Sinon le modèle verrait des images légèrement différentes de celles de son entraînement. Un test le vérifie (`PreprocessingParitySpec`).
- **Parallélisme** : les images d'un micro-batch sont réparties entre les 8 cœurs (`local[*]`).
- **Agrégations en temps réel** (`Aggregations.scala`) : nombre d'images par fenêtre de 10 s, avec un *watermark* de 30 s (Spark peut oublier les vieilles fenêtres, ce qui borne la mémoire), et une matrice de confusion cumulée. Elles relisent `output/predictions` sans rappeler le modèle, et sont écrites dans `output/aggregates`.
- **Mesures** (`MetricsListener.scala`) : pour chaque micro-batch, durées internes de Spark, nombre d'images et heure de fin, dans `logs/consumer-batches.csv`. La mesure ne ralentit pas ce qu'elle mesure (API de suivi de Spark).
- **`ModelBenchmark.scala`** : mesure le prétraitement et le modèle **seuls**, sans Spark : c'est le plafond théorique.

Les durées affichées dans le dashboard se lisent ainsi :

| Nom | Signification |
|---|---|
| `add_batch_ms` | Lecture + prétraitement + inférence + écriture Parquet |
| `latest_offset_ms`, `get_batch_ms` | Découverte des nouveaux fichiers |
| `wal_commit_ms`, `commit_offsets_ms` | Checkpoint (la « paperasse ») |

### 2.4 `ml-service` (Python) : l'école de cuisine, hors ligne

Il ne tourne **pas** pendant le streaming. Il sert avant (préparer le modèle) et après (mesurer la justesse).

| Commande `train_model.py` | Rôle |
|---|---|
| `inspect` | Affiche le contrat du modèle : entrée 150 × 150 × 3, sortie = probabilité de pneumonie, 4,8 millions de paramètres |
| `evaluate` | Évalue le modèle sur les 624 images de `test/` et écrit les scores dans `artifacts/` |
| `export` | Convertit le modèle Keras en **ONNX** (`models/classifier.onnx`) et vérifie que les deux donnent les mêmes probabilités ; sinon rien n'est exporté |
| `monitor` | Relit `output/` après le streaming et calcule la justesse sur le flux |
| `train` | Réentraîne le même réseau avec une séparation train / validation corrigée |

**Pourquoi ONNX ?** Le modèle est écrit en Python (Keras), mais le Consumer est en Scala (Java). ONNX est un format standard que Java sait exécuter (ONNX Runtime). Le Consumer charge donc le fichier et prédit lui-même, sans appeler de service Python.

Le package `pneumonia_ml/` contient : `settings.py` (lit le même `config.properties`), `preprocessing.py` (le prétraitement de référence, Pillow), `dataset.py`, `model.py`, `evaluation.py`, `onnx_export.py`.

### 2.5 `dashboard` (Python, Streamlit) : l'écran en salle

Il **lit seulement** les fichiers du pipeline et ne refait aucune prédiction. S'il est arrêté, le pipeline continue.

| Onglet | Contenu |
|---|---|
| Flux en direct | Images traitées, NORMAL / PNEUMONIA, rejets, échecs, file d'attente, courbes cumulées, distribution des scores, fenêtres de temps, justesse en direct |
| Performances | Débit récent, nombre et durée des micro-batches (décomposée), images par micro-batch, latence p50 / p95 |
| Benchmarks | Résultats des sessions de `benchmark/results/` |
| Modèle | Évaluation hors ligne (`artifacts/`) |

`results_reader.py` ne lit que les fichiers Parquet **validés** par Spark (journal `_spark_metadata`) : jamais un fichier en cours d'écriture.

### 2.6 `benchmark` (Python + un petit programme Scala) : le test de charge

| Fichier | Rôle |
|---|---|
| `plan.csv` | La liste des expériences (une ligne = un réglage, répété 3 fois) |
| `run_benchmark.py` | Pour chaque essai : lance un Consumer dans des dossiers à part, envoie 10 images de chauffe (non comptées), fait publier N images au Producer, attend la fin, arrête tout et calcule les métriques |
| `analysis.py` | Reconstitue la chronologie de chaque image et calcule débit, latence, occupation de Spark et « suit / ne suit pas » |
| `WriteLauncher.scala` | Écrit `target/benchmark/java-launch.args` : la commande Java complète pour lancer Producer et Consumer **sans passer par sbt** (aussi utilisée par les scripts `run-*`) |

Résultats : `benchmark/results/<session>/summary.md` (synthèse), `results.csv` (un essai par ligne), `model_bench.csv` (modèle seul).

### 2.7 Les scripts (`scripts/`)

| Script | Rôle |
|---|---|
| `setup-python.ps1` | Crée le `.venv` et installe TensorFlow, ONNX, Streamlit… |
| `export-model.ps1` | Exporte le modèle en ONNX |
| `check-env.ps1` | Vérifie Java 17, sbt, Hadoop, le venv, le modèle et le dataset |
| `run-consumer.ps1` | Lance le Consumer (terminal 1) |
| `run-dashboard.ps1` | Lance Streamlit sur http://localhost:8501 (terminal 2) |
| `run-producer.ps1` | Lance le Producer (terminal 3) |
| `_launch.ps1` | Partie commune de `run-consumer` et `run-producer` (ajoutée, voir section 3) |
| `reset-pipeline.ps1` | Vide `data/incoming`, `output/`, les checkpoints et `logs/` pour une nouvelle démo |
| `benchmark.ps1` | Lance le benchmark |

Chaque script `.ps1` a son équivalent `.sh` pour macOS / Linux.

### 2.8 `config.properties` et les dossiers

Un seul fichier de configuration, lu par **tous** les modules (Scala et Python). N'importe quelle clé peut être changée pour un seul lancement : `.\scripts\run-producer.ps1 producer.batch-size=20`.

| Dossier | Contenu |
|---|---|
| `data/chest_xray/` | Le dataset d'origine (jamais modifié) |
| `data/incoming/` | Le « comptoir » : images déposées par le Producer |
| `output/predictions/`, `output/aggregates/` | Résultats du Consumer |
| `checkpoint/` | Mémoire de Spark et du Producer (ne pas supprimer entre deux runs, sauf reset) |
| `logs/` | Journaux CSV des lots et des micro-batches |
| `models/` | `classifier.keras` (Python) et `classifier.onnx` (Consumer) |
| `artifacts/` | Scores du modèle (évaluation hors ligne) |
| `benchmark/results/` | Résultats des benchmarks |

---

## 3. Ce qu'on a changé depuis le début, et pourquoi

### 3.1 Installation de l'environnement

| Problème | Cause | Correction |
|---|---|---|
| PowerShell refusait `setup-python.ps1` | Windows bloque les scripts téléchargés d'Internet | `Get-ChildItem .\scripts\*.ps1 \| Unblock-File` (une seule fois) |
| `setup-python.ps1` plantait | Il cherchait Python 3.12 (absent) et s'arrêtait au lieu d'essayer 3.11 | **Script corrigé** : il passe bien à Python 3.11 |
| Le modèle `classifier.keras` était introuvable | `artifacts/` ne contient que les scores, pas le modèle | Modèle retrouvé dans le projet du T2, copié dans `models/`, puis exporté en ONNX (écart Keras / ONNX : 0,0000001) |

**À savoir sur le modèle** : il a la même architecture que celui documenté à l'origine, mais vient d'un autre entraînement (empreinte `classifier-8520b732009e` au lieu de `8afe52285ca0`). Ses scores sont très proches (section 4.1).

### 3.2 Les tests (`sbt test`)

| Problème | Cause | Correction |
|---|---|---|
| `UnsatisfiedLinkError … NativeIO$Windows` | Un guillemet en trop dans le `PATH` Windows empêchait Java de trouver `hadoop.dll` | Guillemet retiré du `PATH` utilisateur |
| Les tests du Consumer ne compilaient pas | Une variable `info` portait le même nom qu'une méthode de ScalaTest | **`ConsumerUnitSpec.scala`** : renommée `modelInfo` |
| Les tests ne trouvaient pas leurs fichiers de test | sbt 2 range les ressources de test dans un `.jar` | **`project/BuildSettings.scala`** : `Test / exportJars := false` |

Résultat : **38 tests Scala sur 38 passent** (7 `common`, 11 Producer, 20 Consumer).

### 3.3 Consumer et Producer impossibles à lancer en même temps

**Le symptôme** : en lançant le second script, sbt demandait « Create a new server? » ; il fallait arrêter le Producer pour lancer le Consumer, et Streamlit n'affichait que quelques images.

**La cause** : les deux scripts passaient par `sbt …/run`, et sbt n'accepte qu'une seule utilisation à la fois par projet.

**La correction** :
- **`scripts/_launch.ps1`** (nouveau) : sbt ne sert plus qu'à compiler, une seule fois (ou après une modification du code). Chaque programme tourne ensuite directement avec Java, dans son propre processus. `run-consumer.ps1`, `run-producer.ps1` et leurs versions `.sh` l'utilisent.
- **`modules/benchmark/build.sbt` et `WriteLauncher.scala`** : le fichier de lancement pointait vers des `.jar` temporaires, supprimés dès que sbt se fermait. sbt fournit maintenant les vrais chemins. Ce bug aurait aussi cassé `benchmark.ps1`.
- **README** : ligne ajoutée dans la section Dépannage.

### 3.4 Les réglages du pipeline, après les mesures

Deux essais pilotes ont montré que les réglages d'origine ne convenaient pas à la machine :

| Réglage (`config.properties`) | Avant | Après | Pourquoi |
|---|---|---|---|
| `consumer.trigger-interval-ms` | 1000 | **2000** | Avec 1 s de paperasse par passage, un trigger de 1 s ne laisse aucune pause : Spark est occupé à 100 % même à 5 img/s |
| `consumer.max-files-per-trigger` | 50 | **200** | Des passages plus gros amortissent la paperasse : en rafale, 22 img/s avec 50 contre 70 img/s avec 600 |
| `producer.batch-size` | 5 | **10** | Démo à 10 img/s, soit environ 40 % de marge sous le débit temps réel mesuré (25 img/s) |

**`modules/benchmark/plan.csv` refait** : débits de 1 à 40 img/s, avec environ 40 secondes de mesure par essai (avant : 5 secondes seulement à 40 img/s, trop court pour conclure), et des rafales de 600 images. Le README (réglages par défaut, description des phases, section 15 « Résultats mesurés ») a été mis à jour.

### 3.5 Les incidents pendant les mesures (et leur leçon)

| Incident | Effet | Leçon |
|---|---|---|
| Le PC s'est mis en veille, puis Windows Update l'a redémarré pendant le benchmark | Fin de P3 faussée et P4 incomplet | P3 et P4 relancés avec la mise en veille bloquée ; mises à jour à faire avant la démo |
| Run de démo sur batterie | Micro-batches de 14 s, latence de 30 à 39 s | Toujours sur secteur |
| Run sur secteur, mais en mode « Utilisation normale » | Micro-batches de 7 s, latence de 13 à 19 s | Mode **« Meilleures performances »** : retour à environ 1,7 s par micro-batch |

Ces incidents montrent en vrai l'effet « boule de neige » mesuré par le benchmark : quand le Consumer ralentit, les images s'accumulent, les micro-batches grossissent et la latence explose.

### 3.6 Liste des fichiers modifiés

- `scripts/setup-python.ps1`
- `scripts/_launch.ps1` et `scripts/_launch.sh` (nouveaux)
- `scripts/run-consumer.ps1`, `scripts/run-producer.ps1`, `scripts/run-consumer.sh`, `scripts/run-producer.sh`, `scripts/run-streaming.sh`
- `modules/consumer/src/test/scala/consumer/ConsumerUnitSpec.scala`
- `project/BuildSettings.scala`
- `modules/benchmark/build.sbt`, `modules/benchmark/src/main/scala/benchmark/WriteLauncher.scala`
- `modules/benchmark/plan.csv`
- `config.properties`
- `README.md`
- Ajoutés (hors code) : `models/classifier.keras`, `models/classifier.onnx`, les sessions de `benchmark/results/`

---

## 4. Résultats

Machine : Windows 11, Intel Core Ultra 7 258V (8 cœurs), 32 Go de RAM, Java 17, sur secteur.

### 4.1 Le modèle

Évaluation sur les 624 images de `test/` (seuil 0,5) :

| Indicateur | Modèle utilisé (`8520b732009e`) | Modèle documenté à l'origine (`8afe52285ca0`) |
|---|---|---|
| Exactitude | **76,4 %** | 76,3 % |
| ROC AUC | **0,916** | 0,902 |
| Pneumonies détectées (sensibilité) | **99,0 %** (386 / 390) | 97,4 % |
| Cas normaux reconnus (spécificité) | **38,9 %** (91 / 234) | 41,0 % |

Matrice de confusion du modèle utilisé :

| | Prédit NORMAL | Prédit PNEUMONIA |
|---|---|---|
| Vrai NORMAL (234) | 91 | 143 |
| Vrai PNEUMONIA (390) | 4 | 386 |
| **Total** | **95** | **529** |

**Le streaming donne exactement le même résultat.** Après un run complet, le dashboard affiche 624 images traitées, **95 NORMAL et 529 PNEUMONIA**, 0 rejet, 0 échec : les mêmes chiffres que l'évaluation hors ligne. Le prétraitement Scala et l'export ONNX n'ont donc rien changé aux prédictions.

**Lecture** : le modèle rate très peu de pneumonies (4 sur 390), mais donne beaucoup de fausses alertes (143 cas normaux classés pneumonie). Explication probable : le jeu d'entraînement contient environ 3 fois plus de pneumonies que de cas normaux (3 875 contre 1 341). Piste : relever le seuil `ml.threshold` (par exemple 0,7), puis relancer `export-model.ps1`, car le seuil est enregistré dans le fichier ONNX.

> Les fichiers de `artifacts/` et la ligne « Modèle fourni » de la section 15 du README décrivent encore l'ancien modèle. Pour les aligner : `.\.venv\Scripts\python.exe modules\ml-service\train_model.py evaluate`.

### 4.2 Le modèle seul, sans Spark (plafond théorique)

| Étape | Temps par image | Images par seconde (1 cœur) |
|---|---|---|
| Prétraitement (décodage + RGB + 150 × 150) | 26 à 41 ms | 24 à 38 |
| Inférence ONNX, 1 thread | 4 à 5 ms | 200 à 270 |
| Inférence ONNX, 4 threads | 1,2 à 1,6 ms | 630 à 830 |

Le modèle est 10 à 30 fois plus rapide que le pipeline complet : **ce n'est pas lui qui limite**.

### 4.3 Benchmark complet

Session `benchmark/results/20261215-093600` : 66 essais (22 expériences × 3 répétitions), **0 image perdue, 0 doublon, 0 échec**. P1 et P2 viennent de la première session ; P3, P4 et le modèle seul ont été relancés après la mise en veille du PC.

**P1 : jusqu'où le pipeline suit-il ?** (trigger 2 s, 200 fichiers maximum)

| Débit envoyé | Débit traité | Latence p50 | Latence p95 | Spark occupé | Suit le rythme ? |
|---|---|---|---|---|---|
| 1 img/s | 0,98 | 2,1 s | 2,8 s | 50 % | 3/3 |
| 5 img/s | 4,9 | 2,3 s | 3,0 s | 53 % | 3/3 |
| **10 img/s (démo)** | **9,6** | **2,2 s** | **3,2 s** | **61 %** | **3/3** |
| 15 img/s | 14,4 | 2,5 s | 3,3 s | 70 % | 3/3 |
| 20 img/s | 19,1 | 2,7 s | 3,6 s | 81 % | 3/3 |
| **25 img/s** | **24,1** | 2,7 s | 3,5 s | **91 %** | **3/3 (la limite)** |
| 30 img/s | 28,6 | 3,0 s | 4,0 s | 97 % | 1/3 |
| 40 img/s | 35,9 | 4,0 s | 6,6 s | 100 % | 0/3 |
| Rafale de 600 images | **77** | 7,4 s | 7,7 s | 100 % | (capacité) |

- **Débit temps réel : 25 img/s.** Au-delà, Spark est occupé en permanence, la file d'attente grandit et la latence augmente.
- **Capacité maximale : 77 img/s**, en rafale, au prix de 7 à 8 s d'attente.

Exemple de calcul, à 25 img/s : 50 images arrivent toutes les 2 s, 1 s de paperasse + 50 × 15 ms ≈ 1,8 s de travail. Il reste 0,2 s de marge : le chef suit, de justesse. À 40 img/s : 80 images toutes les 2 s, environ 2,7 s de travail pour 2 s disponibles : le retard s'accumule.

**P2 : quel trigger choisir ?** (15 img/s)

| Trigger | Latence p50 | Latence p95 | Spark occupé | Suit le rythme ? |
|---|---|---|---|---|
| 0,5 s | 1,8 s | 2,8 s | 100 % | 0/3 |
| 1 s | 1,9 s | 2,8 s | 100 % | 0/3 |
| **2 s** | **2,7 s** | **3,5 s** | **64 %** | **3/3** |
| 5 s | 4,5 s | 6,5 s | 44 % | 3/3 |

Avec 0,5 ou 1 s, la latence est un peu plus basse, mais Spark n'a aucune pause : au moindre pic, la file d'attente grandit. Avec 5 s, beaucoup de marge mais plus d'attente. **2 s est le meilleur compromis.**

**P3 : combien de fichiers par micro-batch ?** (rafale de 600 images)

| `max-files-per-trigger` | Débit | Latence p95 |
|---|---|---|
| 50 | 22 img/s | 25,9 s |
| 100 | 33 img/s | 17,4 s |
| 200 | 46 img/s | 12,6 s |
| 600 | 70 img/s | 8,4 s |

Moins de passages, donc moins de paperasse par image.

**P4 : réglages du modèle ONNX** (rafale de 600 images)

| Réglage | Débit |
|---|---|
| 1 thread ONNX par tâche (choisi) | 75 img/s |
| 2 threads ONNX par tâche | 82 img/s |
| Threads par défaut | 76 img/s |
| 1 image par appel ONNX | 75 img/s |
| 32 images par appel ONNX | 76 img/s |

Les écarts sont du même ordre que les variations entre répétitions : changer ces réglages n'apporte presque rien, ce qui confirme que le modèle n'est pas le goulot.

### 4.4 La démonstration

À 10 img/s, sur secteur en mode « Meilleures performances » : environ 10 img/s traitées, environ 1,7 s par micro-batch, toutes les images traitées sans rejet ni échec, et des courbes cumulées qui montent régulièrement (une marche par micro-batch).

---

## 5. Lancer la démonstration

**Avant :**
1. PC **sur secteur**, mode d'alimentation **« Meilleures performances »**, mise en veille désactivée, mises à jour Windows faites.
2. `.\scripts\reset-pipeline.ps1` (répondre `o`) pour repartir de zéro.

**Pendant**, une commande par terminal, dans cet ordre :

```powershell
.\scripts\run-consumer.ps1     # terminal 1 : attendre "En écoute sur ..."
.\scripts\run-dashboard.ps1    # terminal 2 : http://localhost:8501
.\scripts\run-producer.ps1     # terminal 3 : 624 images à 10 img/s, environ 1 minute
```

**Variantes :**
- Flux continu : `.\scripts\run-producer.ps1 producer.loop=true`
- Montrer la saturation : `.\scripts\run-producer.ps1 producer.batch-size=20 producer.interval-ms=500` (40 img/s : la latence grimpe dans l'onglet Performances)

L'interface Spark est disponible sur http://localhost:4040.

### Démo « une image en direct »

Le Consumer doit tourner ; le Producer n'est pas nécessaire. N'importe quelle radio JPEG ou PNG convient :

```powershell
.\scripts\send-image.ps1 data\chest_xray\test\PNEUMONIA\person1_virus_6.jpeg
```

Le script dépose l'image dans `data/incoming` (comme le Producer), attend son résultat et affiche sa chronologie. Exemple réel :

```
  11:36:28.668  T1  déposée dans demo__NORMAL__IM-0001-0001-113628667.jpeg
  11:36:30.001  T2  prise par le micro-batch n° 1 (1 image(s) dans ce micro-batch)
  11:36:31.837  T5  résultat écrit et validé

  Attente du prochain passage de Spark (T2 - T1) : 1,33 s   (trigger = 2000 ms)
  Traitement du micro-batch (T5 - T2)            : 1,84 s
      - découverte du fichier                        : 0,31 s
      - lecture + prétraitement + modèle + écriture  : 0,81 s
      - checkpoint                                   : 0,70 s
      dont, pour cette image : prétraitement 81 ms, modèle 8.3 ms
  TOTAL (T5 - T1)                                : 3,17 s

  Résultat : NORMAL  (probabilité de pneumonie 23.0%, seuil 0.5)
```

- **Attente (0 à 2 s)** : l'image attend le prochain passage de Spark (trigger de 2 s) ; elle dépend du moment où on la dépose.
- **Traitement (environ 1 à 2 s)** : presque tout est du coût fixe (découverte, écriture, checkpoint) ; le modèle lui-même ne prend que quelques millisecondes.
- **Total attendu : environ 2 à 3,5 s.** Le premier envoi après le démarrage est un peu plus lent (mise en route de Java).

---

## 6. Pour l'oral

**Le message principal :**
« Le goulot n'est pas le modèle, qui fait plus de 200 inférences par seconde, mais le coût fixe de chaque micro-batch Spark : environ 1 seconde de checkpoint et d'écriture, contre 15 à 20 ms par image. On a donc choisi un trigger de 2 s (phase P2) et 200 fichiers maximum par micro-batch (phase P3). Résultat : 25 img/s en temps réel sur notre machine, 77 img/s en rafale. On fait la démo à 10 img/s pour garder de la marge. »

**Questions probables :**

| Question | Réponse courte |
|---|---|
| Pourquoi ONNX ? | Le modèle est en Python, le Consumer en Scala. ONNX permet de l'exécuter directement dans Spark, sans API ni service à appeler. |
| Comment savez-vous que Scala prédit comme Python ? | Test pixel par pixel du prétraitement, vérification à l'export, et le streaming donne exactement la même matrice de confusion (95 / 529) que l'évaluation hors ligne. |
| Que se passe-t-il si le Consumer redémarre ? | Le checkpoint retient les fichiers déjà traités : pas de doublon, pas de perte (testé). |
| Une image corrompue ? | Elle est notée `REJECTED` avec un code d'erreur ; les autres continuent. |
| Pourquoi pas un trigger d'1 s ? | Mesuré en P2 : Spark est occupé à 100 %, sans marge au moindre pic. |
| Au-delà de 25 img/s ? | La file d'attente grandit et la latence augmente (P1 à 40 img/s). Pour aller plus loin : plus de cœurs, un cluster, ou un stockage plus rapide pour le checkpoint. |
| Le modèle est-il bon ? | Il détecte 99 % des pneumonies mais ne reconnaît que 39 % des cas normaux : biais lié au déséquilibre des données. Le seuil peut se régler sans réentraîner. |

---

## 7. Glossaire

| Terme | Définition simple |
|---|---|
| **Streaming** | Traiter les données au fur et à mesure de leur arrivée, sans attendre d'avoir tout |
| **Micro-batch** | Le paquet d'images que Spark traite à chaque passage |
| **Trigger** | L'intervalle entre deux passages de Spark (2 s) |
| **Checkpoint** | La mémoire de Spark : quels fichiers sont déjà traités, pour reprendre sans rien perdre ni refaire |
| **Parquet** | Format de fichier en colonnes, utilisé pour les résultats |
| **Débit (img/s)** | Nombre d'images traitées par seconde |
| **`e2e_fps`** | Débit de bout en bout, de la première publication au dernier résultat validé |
| **Latence** | Temps entre la publication d'une image et l'enregistrement de sa prédiction |
| **p50 / p95** | Latence de l'image « typique » / de presque la pire (95 % des images font mieux) |
| **Utilisation** | Part du temps où Spark travaille ; à 100 %, il n'a plus aucune pause |
| **Suit le rythme (`keeps_up`)** | Moins de 95 % d'occupation, latence stable et aucune image manquante |
| **Débit temps réel** | Le plus grand débit d'arrivée suivi sur toutes les répétitions (25 img/s) |
| **Capacité** | Débit maximal quand toutes les images arrivent d'un coup (77 img/s) |
| **ONNX** | Format standard de modèle, exécutable en Java comme en Python |
| **Watermark** | Retard maximal accepté pour une image, qui permet à Spark d'oublier les vieilles fenêtres de temps |
| **Sensibilité / spécificité** | Part des pneumonies détectées / part des cas normaux reconnus |
| **sbt** | L'outil qui compile le code Scala |

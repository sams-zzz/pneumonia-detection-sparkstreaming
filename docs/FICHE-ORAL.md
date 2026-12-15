# Fiche de révision — oral

Chaque notion est présentée en trois temps : une phrase simple, l'explication technique, puis le lien vers le
code du projet.

---

## 1. Spark Core
- **Simple :** un moteur qui découpe un travail en tâches et les exécute en parallèle.
- **Technique :** le *driver* construit un plan, découpe les données en *partitions*, et les *executors*
  exécutent une tâche par partition. En mode `local[*]`, tout tourne dans une seule JVM, avec un thread par cœur.
  Un RDD est une collection distribuée immuable. Les *transformations* (`map`) sont paresseuses, et ce sont les
  *actions* (`collect`) qui déclenchent le calcul.
- **Dans le projet (exactement le sujet) :**
  - découverte des images avec `sc.binaryFiles(source)` : seuls les chemins sont utilisés (le contenu n'est
    lu qu'à la copie) ;
  - chaque lot devient `sc.parallelize(tâches).foreachPartition { … }` : chaque partition ouvre UNE fois le
    système de fichiers Hadoop et copie ses images avec `FileUtil.copy`, puis les renomme de façon atomique ;
  - un *accumulateur* (`collectionAccumulator`) rapporte au driver le résultat et l'heure de publication de
    chaque copie (manifeste), puisque `foreachPartition` ne renvoie rien.
- **Cadence fixe :** le lot k démarre à t0 + k × interval-ms, quelle que soit la durée de la copie. Le débit
  d'arrivée vaut donc batch-size / interval-ms : c'est le levier des benchmarks.
- **Piège :** tout ce qu'une tâche utilise doit être *sérialisable*. C'est pour cela que `CopyTask` contient des
  `String`, et pas des `java.nio.file.Path`.

## 2. SparkSession
- Le point d'entrée de Spark SQL et du streaming. Elle encapsule le `SparkContext`.
- Dans `StreamingJob.main`, on écrit `SparkSession.builder().appName(...).master(...)`.

## 3. Structured Streaming et micro-batch
- **Simple :** on écrit le traitement comme sur une table statique, et Spark l'applique à chaque nouvel
  arrivage de données.
- **Technique :** le flux est vu comme une table infinie. À chaque *trigger* (dans le projet toutes les 2 s,
  `Trigger.ProcessingTime`), Spark liste les nouveaux fichiers (au plus `maxFilesPerTrigger`), crée un
  *micro-batch*, le traite, écrit le résultat puis valide le batch dans le checkpoint.
- **Dans le projet (les 5 étapes du sujet, une seule requête "predictions") :**
  - Read : `spark.readStream.format("binaryFile").schema(...).option("maxFilesPerTrigger", 200)` ;
  - Parse / Transform / Predict : `.as[IncomingFile].mapPartitions(BatchInference.processPartition)` ;
  - Write : `.writeStream.format("parquet").option("checkpointLocation", …).start("output/predictions")`.
- **Le trigger est un objectif, pas une garantie :** si un micro-batch dure 3 s, le suivant démarre dès la fin.
  Si les images arrivent plus vite que le Consumer ne les traite, la file d'attente grandit (benchmark P1).
- **Taille des lots du Producer ≠ taille des micro-batches :** Spark prend tout ce qui est arrivé depuis le
  dernier déclenchement, dans la limite de `maxFilesPerTrigger`. 10 images par seconde avec un trigger
  de 2 s donnent des micro-batches d'environ 20 images (mesuré : 19,4 en moyenne).

## 4. DataFrame et Dataset
- Un DataFrame est un `Dataset[Row]` sans type statique. Un `Dataset[T]` est typé à la compilation.
- **Dans le projet :**
  - `batch.as[IncomingFile]` donne un `Dataset[IncomingFile]` ;
  - `mapPartitions` produit un `Dataset[PredictionRecord]`, et le schéma Parquet est déduit de la case class.
- **Pourquoi `mapPartitions` plutôt que `map` :** on récupère le modèle ONNX une fois par partition et on
  prédit les images par lots de 16 (un seul appel au modèle par lot), au lieu d'un appel par image.
- **Parallélisme :** les partitions d'un micro-batch sont traitées en même temps (une tâche par cœur). L'ancienne
  version faisait `coalesce(1)` avant d'écrire, ce qui forçait tout le micro-batch dans UNE seule tâche.
- La consigne « pas de RDD dans le Consumer » est respectée : on n'utilise que l'API Dataset/DataFrame.

## 5. Source de fichiers et détection des nouveaux fichiers
- La source de fichiers liste le répertoire à chaque trigger. Elle traite les fichiers **jamais vus**
  (mémorisés dans `checkpoint/consumer/sources/0`) et ignore les noms qui commencent par `.` ou `_`.
- **Pourquoi `binaryFile` et pas `image` :**
  - en streaming, une source de fichiers exige un schéma explicite ;
  - `binaryFile` donne les octets bruts (`path`, `modificationTime`, `length`, `content`) : c'est notre code
    (`ImagePreprocessing`) qui les décode, exactement comme Pillow à l'entraînement ;
  - le format `image` décoderait l'image à sa façon (conversion des gris différente de Pillow), et un fichier
    corrompu produirait une ligne vide au lieu d'un rejet explicite.
- **Écriture atomique :** le Producer écrit `.nom.tmp` (invisible pour Spark), puis le renomme. Un renommage
  sur un même disque est atomique : Spark ne lit jamais une image à moitié copiée.

## 6. Checkpointing
- **Simple :** le « marque-page » du flux.
- **Contenu de `checkpoint/consumer/`** :

  | Dossier | Contenu |
  |---|---|
  | `offsets/` | ce que le batch N va traiter (écrit **avant** le traitement) |
  | `commits/` | les batches terminés |
  | `sources/` | les fichiers déjà vus |
- **Reprise :** si `offsets/N` existe mais pas `commits/N`, Spark **rejoue** le batch N avec exactement les
  mêmes fichiers.
- **Piège :** si on supprime le checkpoint sans vider `output/`, tous les fichiers sont retraités. Si on change
  le répertoire surveillé, il faut un nouveau checkpoint.

## 7. Idempotence et doublons
- **Idempotent** veut dire que faire l'opération deux fois donne le même résultat qu'une seule fois.
- Le puits Parquet de Spark (`writeStream.format("parquet")`) tient un journal `output/predictions/_spark_metadata` :
  les fichiers d'un micro-batch n'y sont inscrits qu'une fois le batch validé. Un batch interrompu puis rejoué
  laisse au pire des fichiers orphelins, que **tous** les lecteurs ignorent (Spark, Streamlit, benchmark lisent
  ce journal). C'est l'« exactly-once natif » du tableau DStream vs Structured Streaming du cours.
- Le Producer tient un état (`checkpoint/producer/sent-files.txt`) et ne réécrit jamais un fichier existant.
- **Ce qu'on ne promet pas :** l'exactly-once de l'**inférence**. Un rejeu refait les prédictions des mêmes
  images (*at-least-once* sur les calculs). C'est sans conséquence : une prédiction n'a pas d'effet de bord et
  le modèle est déterministe. Le benchmark compte les doublons éventuels au lieu de les masquer.

## 8. Inférence et classification d'images
- Le modèle est un CNN :
  - 3 couches Conv2D/MaxPooling (32, 64 puis 128 filtres) ;
  - une couche Dense(128), puis Dropout(0,5) ;
  - une couche Dense(1) avec une sigmoïde.
- **Entrée :** une image RGB 150×150 dont les pixels sont divisés par 255. Les radios sont en niveaux de gris,
  donc les 3 canaux sont identiques.
- **Sortie :** p = P(PNEUMONIA). Le label est PNEUMONIA si p > 0,5. La confiance vaut p ou 1 − p.
- **Cohérence entraînement / inférence :** à l'entraînement, Python prépare les images avec Pillow
  (`preprocess_bytes`) ; en streaming, c'est le Consumer Scala (`ImagePreprocessing`). Le code Scala reproduit
  Pillow à l'identique (même conversion en gris → RGB, même redimensionnement bicubique), et le test
  `PreprocessingParitySpec` vérifie **zéro pixel de différence** sur des images de référence produites par
  Pillow. De bout en bout, les probabilités du Consumer et celles de Keras diffèrent de moins de 1e-6.

## 9. ONNX : le modèle exécuté dans le Consumer
- **Simple :** ONNX est un format de fichier standard pour les modèles. Le modèle entraîné en Python (Keras)
  est enregistré dans ce format, et le Consumer Scala l'exécute lui-même avec la librairie ONNX Runtime.
- **Le schéma du cours, flèche par flèche :**
  - service ML → modèle : `train_model.py export` écrit `models/classifier.onnx` (flèche « export modèle ») ;
  - modèle → Consumer : `OnnxModel.get` charge le fichier au démarrage (flèche « chargement modèle ») ;
  - output → service ML : `train_model.py monitor` lit les résultats du streaming (flèche « lecture »).
  Aucune API, aucun appel réseau pendant le streaming.
- **Export :** le CNN n'utilise que des couches simples. `onnx_export.py` traduit chaque couche en opération
  ONNX standard (Conv, MaxPool, MatMul, Relu, Sigmoid) avec les poids appris, puis **vérifie** que le modèle
  ONNX donne les mêmes probabilités que Keras (écart < 1e-4, sinon rien n'est exporté). On n'utilise pas
  `tf2onnx`, dont la compatibilité avec Keras 3 / TensorFlow 2.20 est fragile.
- **Métadonnées dans le fichier :** version (empreinte du modèle Keras), seuil, taille d'image, classes. Le
  Consumer les lit : il n'y a rien à recopier à la main entre Python et Scala.
- **Rechargement à chaud :** à chaque micro-batch, le Consumer regarde si le fichier .onnx a changé. Si le
  service ML exporte un nouveau modèle, il est rechargé sans redémarrer le streaming. Un fichier invalide est
  ignoré (l'ancien modèle continue de servir).
- **Le piège évité :** le *training/serving skew* (images préparées différemment en production). D'où la
  réécriture exacte du prétraitement de Pillow en Scala, vérifiée pixel par pixel (section 8).

## 10. Parquet et schéma des résultats
- Parquet est un format **colonnaire**, compressé, et qui embarque son schéma. On lit vite une seule colonne,
  et il est lisible par Spark comme par pandas/pyarrow.
- Le schéma provient de la case class `PredictionRecord` : un champ `Option[...]` devient une colonne nullable.
- Il y a une ligne par fichier reçu, **même rejeté**, avec un `status` et un `error_code`. Rien ne disparaît
  silencieusement.

## 11. Streamlit
- Le script Python est réexécuté de haut en bas à chaque interaction. `st.fragment(run_every=…)` ne
  rafraîchit que la zone des résultats.
- Il **lit** `output/` et `logs/` et ne prédit rien : il est hors du chemin critique (on peut l'arrêter, le
  pipeline continue). Python pur, aucune dépendance à Spark.
- Il ne lit que les fichiers Parquet listés dans `_spark_metadata` (comme Spark), et chaque fichier une seule
  fois (`st.cache_data`) : un fichier validé ne change plus.
- Onglets : flux en direct (prédictions, fenêtres de temps), performances (débit, durée des micro-batches,
  latence de bout en bout), benchmarks, modèle (évaluation hors ligne).

## 12. Limites de la classification médicale
- Le dataset est **déséquilibré** (environ 3 PNEUMONIA pour 1 NORMAL dans train) et le modèle ne pondérait pas
  les classes. Résultat sur test : rappel NORMAL de 39 % (143 radios normales sur 234 classées PNEUMONIA), donc beaucoup de
  faux positifs ; en échange, seulement 4 pneumonies manquées sur 390.
- Les métriques d'origine sont probablement optimistes, car `test/` a servi à l'EarlyStopping.
- Le dataset provient d'un seul hôpital et ne contient que des enfants : la généralisation est inconnue.
- Le modèle ne sait pas reconnaître une image qui n'est pas une radio, et produit quand même un score.
- Aucune validation clinique : c'est un outil pédagogique, pas un diagnostic.

## 13. Temps d'événement, watermark, état
- **Temps d'événement :** l'heure à laquelle la donnée a été produite (ici l'arrivée de l'image, `received_at`),
  et non l'heure à laquelle Spark la traite. Indispensable pour agréger correctement des données qui arrivent
  en désordre ou en retard.
- **Dans le projet (`Aggregations.scala`) :** une requête relit `output/predictions` comme un flux et compte les
  images par fenêtre de 10 s et par catégorie : `withWatermark("received_at", "30 seconds")` puis
  `groupBy(window(col("received_at"), "10 seconds"), col("category"))`, en mode *update*.
- **Watermark :** « une image ne peut pas arriver avec plus de 30 s de retard ». Spark peut alors oublier les
  fenêtres trop anciennes : l'**état** (en mémoire et dans le checkpoint) reste borné (point clé n° 5 du cours).
- Deuxième agrégation : le tableau vérité × prédiction (matrice de confusion en continu), en mode *complete* ;
  son état est borné par nature (3 × 4 combinaisons), il n'a pas besoin de watermark.
- **Pourquoi relire `output/` plutôt que brancher ces agrégations sur la source d'images :** chaque requête
  relit sa source ; trois requêtes sur les images = trois fois le prétraitement et l'inférence. Ici le modèle
  n'est appelé qu'une fois par image.

## 14. Mesurer le temps réel : débit (FPS) et latence
- **Chronologie d'une image :** T1 publication (manifeste du Producer) → T2 début du micro-batch → T5 micro-batch
  écrit et validé (heure de commit, `StreamingQueryListener`). **Latence = T5 − T1.**
- **Débit de bout en bout (`e2e_fps`)** = images terminées / (dernier commit − première publication). À ne pas
  confondre avec le débit du **modèle seul** (prétraitement + ONNX sans Spark), qui est un plafond.
- **Débit temps réel** = le plus grand débit d'arrivée que le Consumer suit : Spark n'est pas saturé (il attend
  entre deux déclenchements : utilisation < 95 %) et la latence ne grandit pas au fil du run. Au-delà, les
  micro-batches s'enchaînent sans pause et la file d'attente grossit indéfiniment.
- **Comment c'est mesuré :** `run_benchmark.py` fait varier les paramètres du Producer (phase P1), puis le
  trigger (P2), `maxFilesPerTrigger` (P3) et l'inférence (P4) ; chaque expérience est répétée 3 fois ; le
  démarrage de Spark et le chargement du modèle ne sont pas chronométrés ; 10 images de chauffe sont exclues.
- **Sans action Spark en plus :** les compteurs viennent de `Dataset.observe`, les durées de la
  `StreamingQueryListener`. L'ancienne version relisait le Parquet deux fois par micro-batch pour compter.
- **Ce qu'on a appris en mesurant :** pour une radiographie de ~1500 px, décoder et redimensionner coûte
  plusieurs fois plus cher que l'inférence ONNX. Le débit est limité par le prétraitement × le nombre de cœurs,
  pas par le modèle.

---

## Questions probables du professeur

**Pourquoi ne pas utiliser `spark.readStream.format("image")` ?**
Il faut des octets bruts pour reproduire exactement le prétraitement de l'entraînement (Pillow). Le format
`image` décode à sa façon, et sur un fichier corrompu il donne une ligne nulle plutôt qu'une erreur traçable.
`binaryFile` avec un schéma explicite fonctionne en streaming. C'est vérifié par le test d'intégration.

**Que se passe-t-il si je coupe le Consumer au milieu d'un micro-batch ?**
Le batch N a son entrée dans `offsets/` mais pas dans `commits/`. Au redémarrage, Spark le rejoue avec les
mêmes fichiers ; ses fichiers Parquet ne sont inscrits dans `_spark_metadata` qu'à la validation : aucune perte,
aucun doublon. Démonstration possible : arrêter avec Ctrl+C pendant un lot, relancer, puis comparer le nombre
de lignes et le nombre de fichiers.

**Et si le modèle n'est pas encore exporté, ou si un nouvel export est corrompu ?**
Au démarrage, le Consumer attend le fichier .onnx (jusqu'à `consumer.model-wait-seconds`), puis s'arrête avec
un message qui indique la commande d'export. Pendant le streaming, un nouveau fichier illisible est ignoré :
l'ancien modèle continue de servir. Il n'y a plus de service à surveiller, puisque le modèle tourne dans le
Consumer.

**Pourquoi ONNX plutôt qu'une API Python ?**
C'est l'architecture demandée : le Consumer charge le modèle exporté. Un seul processus à lancer pour
l'inférence, pas de réseau ni de sérialisation base64, et Spark répartit les prédictions entre ses tâches.

**Comment évitez-vous de lire une image à moitié copiée ?**
Copie dans un fichier caché `.nom.tmp`, puis renommage atomique. Spark ignore les fichiers qui commencent
par un point.

**Pourquoi le Producer utilise-t-il Spark alors qu'une boucle de copie suffirait ?**
C'est imposé par le sujet (`sc.binaryFiles`, `parallelize(...).foreachPartition`, `FileUtil.copy`), et c'est
une démonstration de Spark Core : chaque lot devient un RDD de tâches de copie exécutées en parallèle. Une simple
boucle Java suffirait pour 10 images, mais le parallélisme compte pour les rafales des benchmarks.

**Quel est votre débit temps réel ?**
**25 img/s**, mesuré par `run_benchmark.py` sur la machine de démonstration (Intel Core Ultra 7 258V, 8 cœurs ;
`benchmark/results/20261215-093600/summary.md`) : c'est le plus grand débit d'arrivée de la phase P1 suivi sur
les 3 répétitions (Spark occupé 91 %, latence p95 3,5 s). À 30 img/s : 1 répétition sur 3 ; à 40 img/s : aucune.
La capacité maximale en rafale est de **77 img/s**. La démo tourne à 10 img/s, avec de la marge. On distingue ce
débit du débit du modèle seul (~24 img/s par cœur pour le prétraitement, ~200 img/s pour l'inférence), qui est
un plafond.

**Pourquoi le trigger à 2 s, et pas 500 ms ou 5 s ?**
C'est le résultat de la phase P2 (à 15 img/s). Chaque micro-batch coûte environ 1 s fixe (planification,
checkpoint, écriture). Avec 500 ms ou 1 s, Spark enchaîne les micro-batches sans pause (utilisation 100 %) :
il ne suit plus. Avec 5 s, il suit, mais une image attend en moyenne 2,5 s avant d'être regardée (latence p95
6,5 s). 2 s est le meilleur compromis : il suit (utilisation 64 %) avec une latence p95 de 3,5 s.

**Le modèle est-il ré-entraîné à chaque image ?**
Non. L'entraînement, l'évaluation et l'export sont faits hors ligne, par `train_model.py`. Le Consumer
charge le fichier .onnx exporté et ne fait que de l'inférence ; si on ré-entraîne puis ré-exporte, il
recharge le nouveau modèle tout seul.

**Vos métriques sont-elles fiables ?**
Celles du notebook d'origine sont biaisées : le jeu de test a servi à choisir l'epoch. Le script
`train_model.py evaluate` recalcule les métriques de façon traçable (modèle identifié par son empreinte,
versions des bibliothèques). La commande `train` ré-entraîne avec une validation prise dans train, sans
jamais toucher au test. Streamlit affiche en plus la justesse mesurée sur le flux réel.

**À quoi sert le label dans le nom du fichier ? Ce n'est pas tricher ?**
Il sert uniquement à mesurer la justesse dans Streamlit et dans `train_model.py monitor`. Le modèle ne
reçoit que les pixels de l'image, jamais le nom du fichier.

**Pourquoi un seuil de 0,5 alors que le rappel NORMAL est mauvais ?**
C'est le contrat du modèle d'origine. Le changer en regardant le jeu de test serait une forme de
sur-ajustement. Le fichier de métriques contient une analyse de sensibilité et de spécificité selon le seuil,
pour montrer le compromis. Le seuil est configurable (`ml.threshold`), mais il faudrait le choisir sur un jeu
de validation.

**Quelle garantie de traitement exactement ?**
- Pas de retraitement d'un fichier validé (checkpoint).
- Sortie sans doublon (journal `_spark_metadata` du puits Parquet).
- Prédictions *at-least-once* (un batch rejoué est recalculé).
On n'a donc pas d'exactly-once de bout en bout au sens strict, mais un résultat final équivalent, parce que
l'inférence est déterministe et sans effet de bord.

**Pourquoi `fork := true` dans sbt ?**
Pour lancer Spark dans une JVM séparée de sbt. Cela permet de lui passer les options `--add-opens` requises
sous Java 17, et évite les conflits de classloader avec sbt.

**Pourquoi ne pas avoir remplacé le modèle par la version ré-entraînée ?**
Mesures sur les 624 images de `test/` (modèle utilisé : évalué le 2026-12-15) :

| Modèle | Validation interne | Test : exactitude | Test : rappel NORMAL | Test : ROC AUC |
|---|---|---|---|---|
| Utilisé (`classifier-8520b732009e`) | — | 76,4 % | 38,9 % | 0,916 |
| Ré-entraîné (protocole corrigé) | 97 % | 74,7 % | 33,8 % | 0,924 |

Le modèle utilisé a la même architecture que celui du notebook d'origine (`8afe52285ca0` : 76,3 %, AUC 0,902),
mais vient d'un autre entraînement.

Le modèle ré-entraîné classe un peu mieux (AUC plus élevée), mais il est moins bon au seuil 0,5 : on garde donc
le modèle utilisé. L'écart entre la validation (97 %) et le test (75 %) révèle surtout un **changement de
distribution** entre `train/` et `test/`. Le notebook d'origine masquait en partie ce problème, parce qu'il
validait sur le test. Corriger le protocole n'améliore pas les chiffres : cela les rend **honnêtes**.

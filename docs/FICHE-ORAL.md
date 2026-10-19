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
- **Dans le projet :** `FileProducer.sendBatch` fait `sc.parallelize(tâches).map(AtomicCopier.copy).collect()`.
  Chaque copie est une tâche Spark, et `collect` rapatrie au driver le résultat de chaque copie.
- **Piège :** tout ce qu'une tâche utilise doit être *sérialisable*. C'est pour cela que `CopyTask` contient des
  `String`, et pas des `java.nio.file.Path`.

## 2. SparkSession
- Le point d'entrée de Spark SQL et du streaming. Elle encapsule le `SparkContext`.
- Dans `StreamingJob.main`, on écrit `SparkSession.builder().appName(...).master(...)`.

## 3. Structured Streaming et micro-batch
- **Simple :** on écrit le traitement comme sur une table statique, et Spark l'applique à chaque nouvel
  arrivage de données.
- **Technique :** le flux est vu comme une table infinie. À chaque *trigger* (ici toutes les 5 s,
  `Trigger.ProcessingTime`), Spark liste les nouveaux fichiers, crée un *micro-batch* (un DataFrame statique),
  le traite, puis valide le batch dans le checkpoint.
- **Dans le projet :**
  - `spark.readStream.format("binaryFile").schema(...).option("maxFilesPerTrigger", 50)` ;
  - `writeStream.foreachBatch(...)`.
- **Pourquoi `foreachBatch` :** le traitement de chaque batch est libre (appel HTTP, écriture dans un dossier
  propre au batch, relecture des compteurs). On dispose aussi du `batchId`, qui sert à rendre l'écriture
  idempotente.

## 4. DataFrame et Dataset
- Un DataFrame est un `Dataset[Row]` sans type statique. Un `Dataset[T]` est typé à la compilation.
- **Dans le projet :**
  - `batch.as[IncomingFile]` donne un `Dataset[IncomingFile]` ;
  - `mapPartitions` produit un `Dataset[PredictionRecord]`, et le schéma Parquet est déduit de la case class.
- **Pourquoi `mapPartitions` plutôt que `map` :** on crée un seul client HTTP par partition et on envoie les
  images par lots de 16, au lieu d'ouvrir une connexion par image.
- La consigne « pas de RDD dans le Consumer » est respectée : on n'utilise que l'API Dataset/DataFrame.

## 5. Source de fichiers et détection des nouveaux fichiers
- La source de fichiers liste le répertoire à chaque trigger. Elle traite les fichiers **jamais vus**
  (mémorisés dans `checkpoint/consumer/sources/0`) et ignore les noms qui commencent par `.` ou `_`.
- **Pourquoi `binaryFile` et pas `image` :**
  - en streaming, une source de fichiers exige un schéma explicite ;
  - `binaryFile` donne les octets bruts (`path`, `modificationTime`, `length`, `content`), qu'on envoie tels
    quels au modèle, qui les décode avec **le même code** qu'à l'entraînement ;
  - le format `image` décoderait l'image en Java, différemment de Pillow, et un fichier corrompu produirait une
    ligne vide au lieu d'un rejet explicite.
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
- Le batch N est toujours écrit dans `output/predictions/batch_00000N` en mode *overwrite*. Un rejeu remplace
  donc le dossier au lieu de l'ajouter une seconde fois.
- Le Producer tient un état (`checkpoint/producer/sent-files.txt`) et ne réécrit jamais un fichier existant.
- Streamlit ne lit que les dossiers contenant `_SUCCESS` (dossier complet), et déduplique par nom de fichier
  par sécurité.
- **Ce qu'on ne promet pas :** l'exactly-once de bout en bout. Un rejeu rappelle l'API pour les mêmes images
  (*at-least-once* sur les appels). C'est acceptable, car une prédiction n'a pas d'effet de bord et le modèle
  est déterministe.

## 8. Inférence et classification d'images
- Le modèle est un CNN :
  - 3 couches Conv2D/MaxPooling (32, 64 puis 128 filtres) ;
  - une couche Dense(128), puis Dropout(0,5) ;
  - une couche Dense(1) avec une sigmoïde.
- **Entrée :** une image RGB 150×150 dont les pixels sont divisés par 255. Les radios sont en niveaux de gris,
  donc les 3 canaux sont identiques.
- **Sortie :** p = P(PNEUMONIA). Le label est PNEUMONIA si p > 0,5. La confiance vaut p ou 1 − p.
- **Cohérence entraînement / inférence :** la fonction `preprocess_bytes` est commune aux deux, et un test
  vérifie l'égalité bit à bit avec le code du notebook.

## 9. Pourquoi une API Python plutôt qu'ONNX
- **ONNX** permettrait de charger le modèle dans la JVM du Consumer (avec onnxruntime Java), ce qui est
  conforme à la lettre du schéma. Deux obstacles :
  1. Il faudrait réécrire en Scala le redimensionnement bicubique de Pillow, ce qui crée un risque d'écart entre
     l'entraînement et l'inférence (*training/serving skew*).
  2. La conversion d'un modèle Keras 3 avec `tf2onnx` est fragile.
- **Avec l'API :** un seul prétraitement, testé et partagé. Le modèle est chargé une fois au démarrage, le
  contrat est clair (`/health`, `/predict`), et les erreurs sont détaillées image par image.
- **Coûts :** un processus de plus à lancer, et une latence réseau locale de quelques millisecondes.
- **Schéma :** la flèche « modèle → Consumer » devient « modèle → API » (chargement), plus deux flèches
  « Consumer ⇄ API » (requête et réponse).

## 10. Parquet et schéma des résultats
- Parquet est un format **colonnaire**, compressé, et qui embarque son schéma. On lit vite une seule colonne,
  et il est lisible par Spark comme par pandas/pyarrow.
- Le schéma provient de la case class `PredictionRecord` : un champ `Option[...]` devient une colonne nullable.
- Il y a une ligne par fichier reçu, **même rejeté**, avec un `status` et un `error_code`. Rien ne disparaît
  silencieusement.

## 11. Streamlit
- Le script Python est réexécuté de haut en bas à chaque interaction. `st.fragment(run_every=…)` ne
  rafraîchit que la zone des résultats.
- Il **lit** `output/` et ne prédit rien.
- `st.cache_data` est indexé sur la date de `_SUCCESS` : un micro-batch terminé n'est lu qu'une fois.
- Il gère le cas « aucun résultat », les dossiers en cours d'écriture et un CSV dont la dernière ligne est
  incomplète.

## 12. Limites de la classification médicale
- Le dataset est **déséquilibré** (environ 3 PNEUMONIA pour 1 NORMAL dans train) et le modèle ne pondérait pas
  les classes. Résultat annoncé sur test : rappel NORMAL de 41 %, donc beaucoup de faux positifs.
- Les métriques d'origine sont probablement optimistes, car `test/` a servi à l'EarlyStopping.
- Le dataset provient d'un seul hôpital et ne contient que des enfants : la généralisation est inconnue.
- Le modèle ne sait pas reconnaître une image qui n'est pas une radio, et produit quand même un score.
- Aucune validation clinique : c'est un outil pédagogique, pas un diagnostic.

---

## Questions probables du professeur

**Pourquoi ne pas utiliser `spark.readStream.format("image")` ?**
Il faut des octets bruts pour reproduire exactement le prétraitement du modèle (Pillow). Le format `image`
décode en Java, et sur un fichier corrompu il donne une ligne nulle plutôt qu'une erreur traçable.
`binaryFile` avec un schéma explicite fonctionne en streaming. C'est vérifié par le test d'intégration.

**Que se passe-t-il si je coupe le Consumer au milieu d'un micro-batch ?**
Le batch N a son entrée dans `offsets/` mais pas dans `commits/`. Au redémarrage, Spark le rejoue avec les
mêmes fichiers, et l'écriture réécrit `batch_N` : aucune perte, aucun doublon. Démonstration possible :
arrêter avec Ctrl+C pendant un lot, relancer, puis comparer le nombre de lignes et le nombre de fichiers.

**Et si le service ML tombe ?**
Le client réessaie 4 fois en doublant le délai à chaque fois (1, 2, 4 puis 8 s). Si l'API ne répond toujours
pas, le micro-batch échoue et la requête s'arrête avec un message explicite. Comme ce batch n'est pas validé,
il est rejoué au redémarrage.

**Comment évitez-vous de lire une image à moitié copiée ?**
Copie dans un fichier caché `.nom.tmp`, puis renommage atomique. Spark ignore les fichiers qui commencent
par un point.

**Pourquoi le Producer utilise-t-il Spark alors qu'une boucle de copie suffirait ?**
C'est imposé par le template du cours, et c'est aussi une démonstration de Spark Core : chaque lot devient un
RDD de tâches de copie exécutées en parallèle, et le driver agrège les résultats. Une simple boucle Java
suffirait pour 5 images, mais le parallélisme devient utile pour de gros lots (`load-test.ps1`).

**Le modèle est-il ré-entraîné à chaque image ?**
Non. L'entraînement et l'évaluation sont faits une fois, hors ligne, par `train_model.py`. L'API charge le
fichier exporté au démarrage et ne fait que de l'inférence.

**Vos métriques sont-elles fiables ?**
Celles du notebook d'origine sont biaisées : le jeu de test a servi à choisir l'epoch. Le script
`train_model.py evaluate` recalcule les métriques de façon traçable (modèle identifié par son empreinte,
versions des bibliothèques). La commande `train` ré-entraîne avec une validation prise dans train, sans
jamais toucher au test. Streamlit affiche en plus la justesse mesurée sur le flux réel.

**À quoi sert le label dans le nom du fichier ? Ce n'est pas tricher ?**
Il sert uniquement à mesurer la justesse dans Streamlit. Le Consumer envoie au modèle les octets de l'image,
jamais le nom du fichier comme donnée d'entrée. Le service ML ne l'utilise que pour le renvoyer dans la
réponse.

**Pourquoi un seuil de 0,5 alors que le rappel NORMAL est mauvais ?**
C'est le contrat du modèle d'origine. Le changer en regardant le jeu de test serait une forme de
sur-ajustement. Le fichier de métriques contient une analyse de sensibilité et de spécificité selon le seuil,
pour montrer le compromis. Le seuil est configurable (`ml.threshold`), mais il faudrait le choisir sur un jeu
de validation.

**Quelle garantie de traitement exactement ?**
- Pas de retraitement d'un fichier validé (checkpoint).
- Sortie sans doublon (écriture idempotente par `batchId`).
- Appels au modèle *at-least-once*.
On n'a donc pas d'exactly-once de bout en bout au sens strict, mais un résultat final équivalent, parce que
l'inférence est déterministe et sans effet de bord.

**Pourquoi `fork := true` dans sbt ?**
Pour lancer Spark dans une JVM séparée de sbt. Cela permet de lui passer les options `--add-opens` requises
sous Java 17, et évite les conflits de classloader avec sbt.

**Pourquoi ne pas avoir remplacé le modèle par la version ré-entraînée ?**
Mesures du 2026-10-17 :

| Modèle | Validation interne | Test : exactitude | Test : rappel NORMAL | Test : ROC AUC |
|---|---|---|---|---|
| Fourni (notebook) | — | 76,3 % | 41,0 % | 0,902 |
| Ré-entraîné (protocole corrigé) | 97 % | 74,7 % | 33,8 % | 0,924 |

Le modèle ré-entraîné classe un peu mieux (AUC plus élevée), mais il est moins bon au seuil 0,5 : on garde donc
le modèle d'origine. L'écart entre la validation (97 %) et le test (75 %) révèle surtout un **changement de
distribution** entre `train/` et `test/`. Le notebook d'origine masquait en partie ce problème, parce qu'il
validait sur le test. Corriger le protocole n'améliore pas les chiffres : cela les rend **honnêtes**.

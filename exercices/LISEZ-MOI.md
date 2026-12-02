# Livret d'exercices – code à compléter

Formation Spark 4 & Machine Learning (Scala). 37 exercices courts pour réviser les trois journées, dont 15 mini-exercices de 5 minutes.
Dans chaque fichier, une partie du code est remplacée par `____` : à vous de la retrouver.

| N° | Jour | Exercice | Notion | Durée | Niveau |
|---|---|---|---|---|---|
| 1 | 1 | `exercice-01-lire-compter-filtrer.scala` | DataFrame : read, count, filter, orderBy | 8 min | ★ |
| 2 | 1 | `exercice-02-top5-zones-avec-noms.scala` | groupBy, join, orderBy | 12 min | ★★ |
| 3 | 1 | `exercice-03-sql-heures-les-plus-cheres.scala` | Spark SQL : vue temporaire, AVG, GROUP BY, ORDER BY | 12 min | ★★ |
| 4 | 1 | `exercice-04-rdd-courses-par-paiement.scala` | RDD : textFile, map, reduceByKey, collect | 15 min | ★★★ |
| 5 | 1 | `exercice-05-parquet-un-dossier-par-jour.scala` | to_date, partitionBy, élagage de partitions | 15 min | ★★★ |
| 6 | 2 | `exercice-06-regression-duree-course.scala` | Pipeline, VectorAssembler, LinearRegression, RMSE | 15 min | ★★ |
| 7 | 2 | `exercice-07-arbre-trop-profond.scala` | DecisionTreeClassifier, exactitude, sur-apprentissage | 15 min | ★★★ |
| 8 | 2 | `exercice-08-kmeans-familles-de-zones.scala` | agg, StandardScaler, KMeans | 15 min | ★★★ |
| 9 | 2 | `exercice-09-sauvegarder-recharger-predire.scala` | write, PipelineModel.load, toDF | 10 min | ★★ |
| 10 | 3 | `exercice-10-premier-flux-par-paiement.scala` | readStream, isStreaming, outputMode, start | 15 min | ★★ |
| 11 | 3 | `exercice-11-fenetres-une-heure.scala` | withWatermark, window, mode append, checkpoint | 15 min | ★★★ |
| 12 | 3 | `exercice-12-catalyst-lire-le-plan.scala` | explain, Catalyst, AQE | 10 min | ★★ |
| 13 | 3 | `exercice-13-sink-memoire-et-sql.scala` | sink memory, queryName, spark.sql | 10 min | ★ |
| 14 | 3 | `exercice-14-flux-joint-a-une-table.scala` | jointure flux-statique, agrégation en continu | 12 min | ★★ |
| 15 | 3 | `exercice-15-paquets-et-metriques.scala` | maxFilesPerTrigger, Trigger.AvailableNow, recentProgress | 12 min | ★★ |
| 16 | 3 | `exercice-16-modes-complete-et-update.scala` | outputMode, foreachBatch | 15 min | ★★★ |
| 17 | 3 | `exercice-17-fenetres-glissantes.scala` | window(durée, glissement), mode complete | 12 min | ★★ |
| 18 | 3 | `exercice-18-checkpoint-reprise.scala` | checkpointLocation, reprise, exactly-once | 15 min | ★★★ |
| 19 | 3 | `exercice-19-dataset-type.scala` | case class, as[T], filter et map typés | 12 min | ★★ |
| 20 | 3 | `exercice-20-aqe-regroupe-les-partitions.scala` | spark.sql.shuffle.partitions, AQE, getNumPartitions | 10 min | ★★ |
| 21 | 3 | `exercice-21-jointure-par-diffusion.scala` | BroadcastHashJoin, SortMergeJoin, broadcast | 12 min | ★★★ |
| 22 | 3 | `exercice-22-modele-applique-au-flux.scala` | Pipeline entraîné en batch, transform sur un flux | 15 min | ★★★ |
| 23 | 3 | `exercice-23-mini-flux-ou-table.scala` | isStreaming | 5 min | ★ |
| 24 | 3 | `exercice-24-mini-colonnes-du-flux.scala` | printSchema, columns | 5 min | ★ |
| 25 | 3 | `exercice-25-mini-fichiers-du-simulateur.scala` | lecture batch des fichiers JSON | 5 min | ★ |
| 26 | 3 | `exercice-26-mini-show-interdit-sur-un-flux.scala` | un flux se lance avec writeStream.start() | 5 min | ★ |
| 27 | 3 | `exercice-27-mini-console-trois-lignes.scala` | sink console, numRows | 5 min | ★ |
| 28 | 3 | `exercice-28-mini-arreter-un-flux.scala` | Trigger.ProcessingTime, stop, spark.streams.active | 6 min | ★★ |
| 29 | 3 | `exercice-29-mini-filtrer-un-flux.scala` | filter sur un flux, mode append | 5 min | ★ |
| 30 | 3 | `exercice-30-mini-zones-distinctes.scala` | dropDuplicates sur un flux (état) | 6 min | ★★ |
| 31 | 3 | `exercice-31-mini-colonne-calculee.scala` | withColumn sur un flux, agrégation | 5 min | ★ |
| 32 | 3 | `exercice-32-mini-plan-d-un-flux.scala` | explain sur un flux, StateStoreSave | 5 min | ★★ |
| 33 | 3 | `exercice-33-mini-dataset-de-nombres.scala` | toDS, map, Encoder | 5 min | ★ |
| 34 | 3 | `exercice-34-mini-mettre-en-cache.scala` | cache, storageLevel | 5 min | ★ |
| 35 | 3 | `exercice-35-mini-code-genere.scala` | Tungsten, whole-stage codegen, explain("codegen") | 5 min | ★★ |
| 36 | 3 | `exercice-36-mini-reglages-aqe.scala` | spark.conf.get, AQE | 5 min | ★ |
| 37 | 3 | `exercice-37-mini-trier-un-flux.scala` | orderBy sur un flux, mode complete | 5 min | ★★ |

## Comment faire

1. Ouvrir spark-shell avec le lanceur, depuis le dossier du dépôt : `.\spark4.ps1` (Windows) ou `bash spark4.sh` (Linux, macOS).
2. Ouvrir le fichier de l'exercice dans un éditeur, remplacer chaque `____`, enregistrer.
3. Dans spark-shell : `:load exercices/exercice-01-lire-compter-filtrer.scala`, ou copier-coller les lignes une par une.
4. Comparer avec « ce que vous devez obtenir », en bas du fichier. La réponse est dans `exercices/corriges/`.

## À savoir

- Le 9 se fait après le 6 ; le 11 se fait après le 10, dans la même session spark-shell.
- Les exercices qui lisent `stream/courses` demandent les fichiers du simulateur, comme au TP 9 : 10, 11, 13, 14, 15, 16, 17, 18, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 37.
- Les exercices écrivent leurs résultats dans `exercices/out/`, que Git ignore.
- Tous les résultats indiqués ont été obtenus en exécutant les corrigés (Spark 4.3.0, Scala 2.13).

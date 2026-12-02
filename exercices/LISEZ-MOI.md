# Livret d'exercices – code à compléter

Formation Spark 4 & Machine Learning (Scala). Douze exercices courts pour réviser les trois journées.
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

## Comment faire

1. Ouvrir spark-shell avec le lanceur, depuis le dossier du dépôt : `.\spark4.ps1` (Windows) ou `bash spark4.sh` (Linux, macOS).
2. Ouvrir le fichier de l'exercice dans un éditeur, remplacer chaque `____`, enregistrer.
3. Dans spark-shell : `:load exercices/exercice-01-lire-compter-filtrer.scala`, ou copier-coller les lignes une par une.
4. Comparer avec « ce que vous devez obtenir », en bas du fichier. La réponse est dans `exercices/corriges/`.

## À savoir

- L'exercice 9 se fait après le 6, et le 11 après le 10, dans la même session spark-shell.
- Les exercices 10 et 11 lisent les fichiers du simulateur (`stream/courses`), comme au TP 9.
- Les exercices écrivent leurs résultats dans `exercices/out/`, que Git ignore.
- Tous les résultats indiqués ont été obtenus en exécutant les corrigés (Spark 4.3.0, Scala 2.13).

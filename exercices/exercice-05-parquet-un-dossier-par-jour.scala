// ================================================================================================
//  EXERCICE 5 - Écrire en Parquet, un dossier par jour
//  Jour 1  ·  15 minutes  ·  niveau 3 sur 3  ·  to_date, partitionBy, élagage de partitions
// ================================================================================================
//  OBJECTIF : ranger les courses dans un dossier par jour, puis vérifier que Spark n'ouvre qu'un dossier quand on demande un seul jour.
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-05-parquet-un-dossier-par-jour.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - to_date garde la date et enlève l'heure.
//    - Pour pouvoir relancer l'exercice sans erreur, le mode d'écriture est overwrite.
//    - Le plan d'exécution s'affiche avec explain() : chercher la ligne PartitionFilters.
//
//  RÉPONSE : exercices/corriges/exercice-05-parquet-un-dossier-par-jour.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// ----- à compléter -----
// 1. Trois colonnes, plus le jour de la course
val parJour = (trips.select("PULocationID", "tpep_pickup_datetime", "total_amount")
  .withColumn("jour", ____(col("tpep_pickup_datetime"))))
// 2. Écrire, avec un dossier par jour
parJour.write.mode("____").____("jour").parquet("exercices/out/trips_par_jour")
// 3. Combien de dossiers ?
new java.io.File("exercices/out/trips_par_jour").list().count(_.startsWith("jour="))
// 4. Relire un seul jour, puis regarder le plan
val relu = spark.read.parquet("exercices/out/trips_par_jour")
relu.filter(col("jour") === "2024-01-20").count()
relu.filter(col("jour") === "2024-01-20").____()

// ----- ce que vous devez obtenir -----
//   nombre de dossiers : 31
//   courses du 20 janvier : 3898
//   dans le plan : PartitionFilters: [isnotnull(jour), (jour = 2024-01-20)]

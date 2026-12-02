// ================================================================================================
//  EXERCICE 5 (CORRIGÉ) - Écrire en Parquet, un dossier par jour
//  Jour 1  ·  15 minutes  ·  niveau 3 sur 3  ·  to_date, partitionBy, élagage de partitions
// ================================================================================================
//  OBJECTIF : ranger les courses dans un dossier par jour, puis vérifier que Spark n'ouvre qu'un dossier quand on demande un seul jour.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-05-parquet-un-dossier-par-jour.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. Trois colonnes, plus le jour de la course
val parJour = (trips.select("PULocationID", "tpep_pickup_datetime", "total_amount")
  .withColumn("jour", to_date(col("tpep_pickup_datetime"))))
// 2. Écrire, avec un dossier par jour
parJour.write.mode("overwrite").partitionBy("jour").parquet("exercices/out/trips_par_jour")
// 3. Combien de dossiers ?
new java.io.File("exercices/out/trips_par_jour").list().count(_.startsWith("jour="))
// 4. Relire un seul jour, puis regarder le plan
val relu = spark.read.parquet("exercices/out/trips_par_jour")
relu.filter(col("jour") === "2024-01-20").count()
relu.filter(col("jour") === "2024-01-20").explain()

// ----- ce que vous devez obtenir -----
//   nombre de dossiers : 31
//   courses du 20 janvier : 3898
//   dans le plan : PartitionFilters: [isnotnull(jour), (jour = 2024-01-20)]

// ----- à comprendre -----
//   Un dossier jour=… est créé par valeur de la colonne jour : 31 jours, 31 dossiers.
//   Le filtre apparaît dans PartitionFilters : Spark écarte 30 dossiers d'après leur nom, sans les ouvrir.

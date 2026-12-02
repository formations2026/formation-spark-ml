// ================================================================================================
//  EXERCICE 3 (CORRIGÉ) - En SQL : les 3 heures les plus chères
//  Jour 1  ·  12 minutes  ·  niveau 2 sur 3  ·  Spark SQL : vue temporaire, AVG, GROUP BY, ORDER BY
// ================================================================================================
//  OBJECTIF : écrire en SQL la requête qui donne les 3 heures de départ au montant moyen le plus élevé.
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-03-sql-heures-les-plus-cheres.scala
// ================================================================================================

import org.apache.spark.sql.functions._
val trips = spark.read.parquet("data/trips.parquet")

// 1. Ajouter l'heure de départ, puis donner un nom SQL au tableau
trips.withColumn("heure", hour(col("tpep_pickup_datetime"))).createOrReplaceTempView("courses")
// 2. La requête
spark.sql("""
  SELECT heure, ROUND(AVG(total_amount), 2) AS montant_moyen, COUNT(*) AS courses
  FROM courses
  GROUP BY heure
  ORDER BY montant_moyen DESC
  LIMIT 3""").show()

// ----- ce que vous devez obtenir -----
//   heure 3 | 28.18 $ | 751 courses
//   heure 7 | 27.77 $ | 5689 courses
//   heure 14 | 27.69 $ | 6470 courses

// ----- à comprendre -----
//   La vue temporaire n'est qu'un nom donné au tableau : rien n'est copié.
//   3 h du matin arrive en tête avec seulement 751 courses : une moyenne calculée sur peu de courses est fragile.

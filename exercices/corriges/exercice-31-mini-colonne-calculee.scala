// ================================================================================================
//  EXERCICE 31 (CORRIGÉ) - Mini : une colonne calculée sur un flux
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  withColumn sur un flux, agrégation
// ================================================================================================
//  OBJECTIF : ajouter le prix au mile à chaque course du flux, puis en calculer la moyenne.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-31-mini-colonne-calculee.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// 1. Le prix au mile, pour les courses de plus d'un mile
val prix = (flux.filter("trip_distance > 1")
  .withColumn("prix_mile", col("total_amount") / col("trip_distance")))
// 2. Sa moyenne sur tout le flux
val q = (prix.agg(round(avg("prix_mile"), 2).as("prix_moyen_mile"))
  .writeStream.format("memory").queryName("prix_mile").outputMode("complete")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
spark.sql("SELECT * FROM prix_mile").show()

// ----- ce que vous devez obtenir -----
//   prix_moyen_mile : 9.61

// ----- à comprendre -----
//   withColumn s'écrit sur un flux exactement comme sur une table.
//   9,61 $ par mile : très proche des 9,59 $ obtenus sur tout l'historique (exercice 19).

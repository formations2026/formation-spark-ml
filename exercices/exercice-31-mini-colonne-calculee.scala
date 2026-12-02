// ================================================================================================
//  EXERCICE 31 - Mini : une colonne calculée sur un flux
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  withColumn sur un flux, agrégation
// ================================================================================================
//  OBJECTIF : ajouter le prix au mile à chaque course du flux, puis en calculer la moyenne.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-31-mini-colonne-calculee.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Ajouter une colonne : withColumn.
//    - La moyenne d'une colonne : avg.
//
//  RÉPONSE : exercices/corriges/exercice-31-mini-colonne-calculee.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. Le prix au mile, pour les courses de plus d'un mile
val prix = (flux.filter("trip_distance > 1")
  .____("prix_mile", col("total_amount") / col("trip_distance")))
// 2. Sa moyenne sur tout le flux
val q = (prix.agg(round(____("prix_mile"), 2).as("prix_moyen_mile"))
  .writeStream.format("memory").queryName("prix_mile").outputMode("complete")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
spark.sql("SELECT * FROM prix_mile").show()

// ----- ce que vous devez obtenir -----
//   prix_moyen_mile : 9.61

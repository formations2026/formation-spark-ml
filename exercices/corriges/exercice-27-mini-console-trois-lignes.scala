// ================================================================================================
//  EXERCICE 27 (CORRIGÉ) - Mini : la console, 3 lignes par paquet
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  sink console, numRows
// ================================================================================================
//  OBJECTIF : afficher le flux dans la console, en limitant chaque paquet à 3 lignes.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-27-mini-console-trois-lignes.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// Afficher 3 colonnes du flux, 3 lignes par paquet seulement
val q = (flux.select("PULocationID", "trip_distance", "total_amount")
  .writeStream.format("console").option("numRows", 3)
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()

// ----- ce que vous devez obtenir -----
//   Batch: 0, puis Batch: 1, puis Batch: 2
//   3 lignes par paquet, par exemple 61 | 2.01 | 18.48

// ----- à comprendre -----
//   numRows limite l'affichage, pas le traitement : tout le paquet est lu.

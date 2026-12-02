// ================================================================================================
//  EXERCICE 23 (CORRIGÉ) - Mini : flux ou table ?
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  isStreaming
// ================================================================================================
//  OBJECTIF : demander à Spark si un DataFrame est une table ou un flux.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-23-mini-flux-ou-table.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// 1. La même donnée, lue comme une table : est-ce un flux ?
spark.read.parquet("data/trips.parquet").isStreaming
// 2. Lue comme un flux
spark.readStream.schema(schema).json("stream/courses").isStreaming

// ----- ce que vous devez obtenir -----
//   spark.read… : false
//   spark.readStream… : true

// ----- à comprendre -----
//   Les mêmes fichiers donnent une table ou un flux : tout dépend de read ou readStream.

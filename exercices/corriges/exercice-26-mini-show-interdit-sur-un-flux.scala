// ================================================================================================
//  EXERCICE 26 (CORRIGÉ) - Mini : pourquoi show() refuse un flux
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  un flux se lance avec writeStream.start()
// ================================================================================================
//  OBJECTIF : provoquer l'erreur qu'on obtient en appelant show() sur un flux, et la lire.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-26-mini-show-interdit-sur-un-flux.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// show() sur un flux : Spark refuse, on attrape l'erreur pour lire son message
try { flux.show() } catch { case e: Exception => println(e.getMessage.take(110)) }

// ----- ce que vous devez obtenir -----
//   Queries with streaming sources must be executed with writeStream.start(), …

// ----- à comprendre -----
//   Un flux n'a pas de fin : show() ou count() ne sauraient pas quand s'arrêter.
//   On lance un flux avec writeStream … start(), puis on regarde le résultat dans un sink.

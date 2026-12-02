// ================================================================================================
//  EXERCICE 25 (CORRIGÉ) - Mini : ce que le simulateur a déposé
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  lecture batch des fichiers JSON
// ================================================================================================
//  OBJECTIF : compter les fichiers déposés par le simulateur, puis les courses qu'ils contiennent, en lecture ordinaire (pas en flux).
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-25-mini-fichiers-du-simulateur.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// 1. Combien de fichiers dans stream/courses ?
new java.io.File("stream/courses").list().count(_.endsWith(".json"))
// 2. Combien de courses au total ? (lecture ordinaire, pas un flux)
spark.read.schema(schema).json("stream/courses").count()

// ----- ce que vous devez obtenir -----
//   fichiers : 30
//   courses : 14992

// ----- à comprendre -----
//   Lu en batch, le dossier donne d'un coup les 14 992 courses que le flux reçoit en plusieurs paquets.

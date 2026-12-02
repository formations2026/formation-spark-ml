// ================================================================================================
//  EXERCICE 24 (CORRIGÉ) - Mini : les colonnes d'un flux
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  printSchema, columns
// ================================================================================================
//  OBJECTIF : afficher la structure du flux et compter ses colonnes, sans rien lancer.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-24-mini-colonnes-du-flux.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// 1. La structure du flux (aucun calcul n'est lancé)
flux.printSchema()
// 2. Combien de colonnes ?
flux.columns.length

// ----- ce que vous devez obtenir -----
//   la structure : 19 colonnes (VendorID, tpep_pickup_datetime …)
//   flux.columns.length : 19

// ----- à comprendre -----
//   printSchema ne lance aucun calcul : il lit le schéma donné au flux.
//   Un flux de fichiers exige un schéma : il ne peut pas le deviner, des fichiers arrivent sans cesse.

// ================================================================================================
//  EXERCICE 23 - Mini : flux ou table ?
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  isStreaming
// ================================================================================================
//  OBJECTIF : demander à Spark si un DataFrame est une table ou un flux.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-23-mini-flux-ou-table.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - La question se pose avec isStreaming.
//    - Un flux se lit avec readStream, une table avec read.
//
//  RÉPONSE : exercices/corriges/exercice-23-mini-flux-ou-table.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. La même donnée, lue comme une table : est-ce un flux ?
spark.read.parquet("data/trips.parquet").____
// 2. Lue comme un flux
spark.____.schema(schema).json("stream/courses").isStreaming

// ----- ce que vous devez obtenir -----
//   spark.read… : false
//   spark.readStream… : true

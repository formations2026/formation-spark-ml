// ================================================================================================
//  EXERCICE 13 (CORRIGÉ) - Interroger un flux en SQL
//  Jour 3  ·  10 minutes  ·  niveau 1 sur 3  ·  sink memory, queryName, spark.sql
// ================================================================================================
//  OBJECTIF : garder le résultat d'un flux en mémoire sous un nom de table, puis l'interroger en SQL comme une table ordinaire.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-13-sink-memoire-et-sql.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// 1. Le nombre de courses par zone de départ, gardé en mémoire sous le nom courses_live
val q = (flux.groupBy("PULocationID").count()
  .writeStream.format("memory").queryName("courses_live")
  .outputMode("complete").trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 2. Interroger le résultat en SQL, comme une table
spark.sql("SELECT PULocationID, count FROM courses_live ORDER BY count DESC LIMIT 5").show()

// ----- ce que vous devez obtenir -----
//   zone 161 | 454
//   zone 237 | 425
//   zone 132 | 396
//   zone 162 | 359
//   zone 230 | 356

// ----- à comprendre -----
//   Le sink memory crée une table temporaire du même nom que queryName : on l'interroge en SQL comme n'importe quelle table.
//   Réservé aux essais : le résultat reste dans la mémoire du driver, il ne passe pas à l'échelle.
//   161 est Midtown Center, la zone la plus fréquentée, comme dans les TP.

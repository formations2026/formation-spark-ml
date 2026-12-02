// ================================================================================================
//  EXERCICE 17 (CORRIGÉ) - Des fenêtres qui glissent
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  window(durée, glissement), mode complete
// ================================================================================================
//  OBJECTIF : compter les courses par fenêtres d'une heure qui avancent de 30 minutes, et constater que chaque course est comptée deux fois.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-17-fenetres-glissantes.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

val avecTs = flux.withColumn("ts", col("tpep_pickup_datetime").cast("timestamp"))
// 1. Fenêtres d'une heure qui avancent de 30 minutes
val glissantes = avecTs.groupBy(window(col("ts"), "1 hour", "30 minutes")).count()
// 2. Garder le résultat en mémoire
val q = (glissantes.writeStream.format("memory").queryName("glissantes")
  .outputMode("complete").trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 3. Le total des comptes, et le nombre de fenêtres
spark.sql("SELECT SUM(count) AS total, COUNT(*) AS fenetres FROM glissantes").show()

// ----- ce que vous devez obtenir -----
//   total | fenetres
//   29984 | 178

// ----- à comprendre -----
//   14 992 courses, comptées chacune dans 2 fenêtres : 29 984.
//   Une fenêtre d'une heure qui avance de 30 minutes recouvre la moitié de la suivante.
//   Fenêtres fixes (sans glissement) : chaque course n'est comptée qu'une fois.

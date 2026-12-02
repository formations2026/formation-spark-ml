// ================================================================================================
//  EXERCICE 30 (CORRIGÉ) - Mini : les zones vues au moins une fois
//  Jour 3  ·  6 minutes  ·  niveau 2 sur 3  ·  dropDuplicates sur un flux (état)
// ================================================================================================
//  OBJECTIF : garder une seule ligne par zone de départ, sur tout le flux, et compter les zones différentes rencontrées.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-30-mini-zones-distinctes.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// 1. Une ligne par zone : Spark se souvient des zones déjà vues (c'est un état)
val q = (flux.select("PULocationID").dropDuplicates("PULocationID")
  .writeStream.format("memory").queryName("zones_vues").outputMode("append")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 2. Combien de zones différentes ?
spark.sql("SELECT COUNT(*) AS zones FROM zones_vues").show()

// ----- ce que vous devez obtenir -----
//   zones : 263

// ----- à comprendre -----
//   dropDuplicates garde en mémoire les zones déjà vues, d'un paquet à l'autre : c'est un état.
//   Les 263 zones de départ apparaissent toutes dans le flux.

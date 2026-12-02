// ================================================================================================
//  EXERCICE 10 (CORRIGÉ) - Un flux : les courses par paiement
//  Jour 3  ·  15 minutes  ·  niveau 2 sur 3  ·  readStream, isStreaming, outputMode, start
// ================================================================================================
//  OBJECTIF : lire les fichiers du simulateur comme un flux, et afficher un compteur par mode de paiement qui se met à jour à chaque paquet.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-10-premier-flux-par-paiement.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

// 1. La structure des courses, empruntée au fichier Parquet
val schema = spark.read.parquet("data/trips.parquet").schema
// 2. Le flux : les fichiers JSON du simulateur, 10 fichiers par paquet
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
flux.isStreaming
// 3. Le compteur par mode de paiement, affiché dans la console
val q = (flux.groupBy("payment_type").count()
  .writeStream.outputMode("complete").format("console")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()

// ----- ce que vous devez obtenir -----
//   flux.isStreaming : true
//   3 tableaux à la suite (Batch: 0, 1, 2) : un par paquet de 10 fichiers
//   dernier tableau : 1 -> 11309 | 2 -> 3234 | 3 -> 281 | 4 -> 168

// ----- à comprendre -----
//   En mode complete, chaque tableau reprend tous les compteurs, mis à jour : 3767, puis 7534, puis 11309 pour la carte.
//   Prérequis : les 30 fichiers du simulateur sont dans stream/courses (terminal 1, comme au TP 9).
//   Trigger.AvailableNow() traite ce qui est disponible puis s'arrête : pratique pour un exercice.

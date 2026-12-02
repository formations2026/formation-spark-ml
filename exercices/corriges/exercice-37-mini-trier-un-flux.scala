// ================================================================================================
//  EXERCICE 37 (CORRIGÉ) - Mini : trier un flux
//  Jour 3  ·  5 minutes  ·  niveau 2 sur 3  ·  orderBy sur un flux, mode complete
// ================================================================================================
//  OBJECTIF : afficher les modes de paiement du plus fréquent au moins fréquent, sur tout le flux.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-37-mini-trier-un-flux.scala
// ================================================================================================

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// Compter par mode de paiement, puis trier : n'est permis qu'en mode complete
val q = (flux.groupBy("payment_type").count().orderBy(desc("count"))
  .writeStream.format("console").outputMode("complete")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()

// ----- ce que vous devez obtenir -----
//   Batch: 0 : 1 | 3767   2 | 1078   3 | 91   4 | 53
//   Batch: 2 : 1 | 11309   2 | 3234   3 | 281   4 | 168

// ----- à comprendre -----
//   Un tri sur un flux n'a de sens que sur un résultat complet : il faut une agrégation et le mode complete.
//   Le tableau est retrié à chaque paquet : la carte (1) reste en tête, les espèces (2) suivent.

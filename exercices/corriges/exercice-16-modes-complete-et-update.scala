// ================================================================================================
//  EXERCICE 16 (CORRIGÉ) - Mode complete ou mode update ?
//  Jour 3  ·  15 minutes  ·  niveau 3 sur 3  ·  outputMode, foreachBatch
// ================================================================================================
//  OBJECTIF : compter, paquet après paquet, combien de lignes Spark renvoie en mode complete puis en mode update, pour la même agrégation.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-16-modes-complete-et-update.scala
// ================================================================================================

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
def vider(d: String) = new scala.reflect.io.Directory(new java.io.File(d)).deleteRecursively()
Seq("exercices/out/cp16a", "exercices/out/cp16b").foreach(vider)

// 1. Une fonction appelée à chaque paquet : elle dit combien de lignes Spark lui envoie
def taille(batch: DataFrame, id: Long): Unit = println(s"paquet $id : ${batch.count()} lignes")
val parZone = flux.groupBy("PULocationID").count()
// 2. Mode complete : le tableau entier, à chaque paquet
val q1 = (parZone.writeStream.outputMode("complete").foreachBatch(taille _)
  .option("checkpointLocation", "exercices/out/cp16a").trigger(Trigger.AvailableNow()).start())
q1.awaitTermination()
// 3. Mode update : seulement les zones dont le compteur a changé
val q2 = (parZone.writeStream.outputMode("update").foreachBatch(taille _)
  .option("checkpointLocation", "exercices/out/cp16b").trigger(Trigger.AvailableNow()).start())
q2.awaitTermination()

// ----- ce que vous devez obtenir -----
//   mode complete : paquet 0 : 263 lignes, paquet 1 : 263, paquet 2 : 263
//   mode update   : paquet 0 : 263 lignes, paquet 1 : 260, paquet 2 : 258

// ----- à comprendre -----
//   En complete, Spark renvoie tout le tableau à chaque paquet : les 263 zones, toujours.
//   En update, seulement les zones dont le compteur a bougé : 260, puis 258. Avec 5 000 courses par paquet, presque toutes bougent ; avec des paquets plus petits, l'écart grandirait.
//   foreachBatch reçoit chaque paquet comme un DataFrame ordinaire : on peut y faire count, write, show…

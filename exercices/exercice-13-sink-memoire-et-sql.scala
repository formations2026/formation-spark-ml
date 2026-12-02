// ================================================================================================
//  EXERCICE 13 - Interroger un flux en SQL
//  Jour 3  ·  10 minutes  ·  niveau 1 sur 3  ·  sink memory, queryName, spark.sql
// ================================================================================================
//  OBJECTIF : garder le résultat d'un flux en mémoire sous un nom de table, puis l'interroger en SQL comme une table ordinaire.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-13-sink-memoire-et-sql.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le sink qui garde le résultat dans la mémoire du driver s'appelle memory.
//    - Le nom de la table se donne avec queryName.
//    - Pour garder le tableau complet à chaque paquet : le mode complete.
//    - Une requête SQL se lance avec spark.sql.
//
//  RÉPONSE : exercices/corriges/exercice-13-sink-memoire-et-sql.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. Le nombre de courses par zone de départ, gardé en mémoire sous le nom courses_live
val q = (flux.groupBy("PULocationID").count()
  .writeStream.format("____").____("courses_live")
  .outputMode("____").trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 2. Interroger le résultat en SQL, comme une table
spark.____("SELECT PULocationID, count FROM courses_live ORDER BY count DESC LIMIT 5").show()

// ----- ce que vous devez obtenir -----
//   zone 161 | 454
//   zone 237 | 425
//   zone 132 | 396
//   zone 162 | 359
//   zone 230 | 356

// ================================================================================================
//  EXERCICE 17 - Des fenêtres qui glissent
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  window(durée, glissement), mode complete
// ================================================================================================
//  OBJECTIF : compter les courses par fenêtres d'une heure qui avancent de 30 minutes, et constater que chaque course est comptée deux fois.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-17-fenetres-glissantes.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Regrouper par tranche de temps : window(colonne, durée, glissement).
//    - Le glissement est la deuxième durée : de combien la fenêtre avance.
//    - Une agrégation sans watermark s'écrit en mode complete.
//    - L'addition de toute une colonne, en SQL : SUM.
//
//  RÉPONSE : exercices/corriges/exercice-17-fenetres-glissantes.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
val avecTs = flux.withColumn("ts", col("tpep_pickup_datetime").cast("timestamp"))
// 1. Fenêtres d'une heure qui avancent de 30 minutes
val glissantes = avecTs.groupBy(____(col("ts"), "1 hour", "____")).count()
// 2. Garder le résultat en mémoire
val q = (glissantes.writeStream.format("memory").queryName("glissantes")
  .outputMode("____").trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 3. Le total des comptes, et le nombre de fenêtres
spark.sql("SELECT ____(count) AS total, COUNT(*) AS fenetres FROM glissantes").show()

// ----- ce que vous devez obtenir -----
//   total | fenetres
//   29984 | 178

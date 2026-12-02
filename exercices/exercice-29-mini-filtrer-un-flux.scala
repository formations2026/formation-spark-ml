// ================================================================================================
//  EXERCICE 29 - Mini : filtrer un flux, sans agréger
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  filter sur un flux, mode append
// ================================================================================================
//  OBJECTIF : garder seulement les courses de plus de 100 $ du flux, puis les compter.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-29-mini-filtrer-un-flux.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Garder certaines lignes : filter.
//    - Sans agrégation, les nouvelles lignes s'ajoutent : le mode append.
//
//  RÉPONSE : exercices/corriges/exercice-29-mini-filtrer-un-flux.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. Les courses de plus de 100 $, gardées en mémoire sous le nom cheres
val q = (flux.____("total_amount > 100")
  .writeStream.format("memory").queryName("cheres").outputMode("____")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 2. Combien ?
spark.sql("SELECT COUNT(*) AS courses, ROUND(MAX(total_amount), 2) AS maxi FROM cheres").show()

// ----- ce que vous devez obtenir -----
//   courses | maxi
//   207 | 184.38

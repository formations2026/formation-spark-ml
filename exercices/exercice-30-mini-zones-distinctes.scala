// ================================================================================================
//  EXERCICE 30 - Mini : les zones vues au moins une fois
//  Jour 3  ·  6 minutes  ·  niveau 2 sur 3  ·  dropDuplicates sur un flux (état)
// ================================================================================================
//  OBJECTIF : garder une seule ligne par zone de départ, sur tout le flux, et compter les zones différentes rencontrées.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-30-mini-zones-distinctes.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Supprimer les doublons d'une colonne : dropDuplicates("colonne").
//    - Sans agrégation, le mode est append.
//
//  RÉPONSE : exercices/corriges/exercice-30-mini-zones-distinctes.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. Une ligne par zone : Spark se souvient des zones déjà vues (c'est un état)
val q = (flux.select("PULocationID").____("PULocationID")
  .writeStream.format("memory").queryName("zones_vues").outputMode("____")
  .trigger(Trigger.AvailableNow()).start())
q.awaitTermination()
// 2. Combien de zones différentes ?
spark.sql("SELECT COUNT(*) AS zones FROM zones_vues").show()

// ----- ce que vous devez obtenir -----
//   zones : 263

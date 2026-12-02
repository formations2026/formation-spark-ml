// ================================================================================================
//  EXERCICE 24 - Mini : les colonnes d'un flux
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  printSchema, columns
// ================================================================================================
//  OBJECTIF : afficher la structure du flux et compter ses colonnes, sans rien lancer.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-24-mini-colonnes-du-flux.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - La structure s'affiche avec printSchema().
//    - La liste des noms de colonnes : columns.
//
//  RÉPONSE : exercices/corriges/exercice-24-mini-colonnes-du-flux.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. La structure du flux (aucun calcul n'est lancé)
flux.____()
// 2. Combien de colonnes ?
flux.____.length

// ----- ce que vous devez obtenir -----
//   la structure : 19 colonnes (VendorID, tpep_pickup_datetime …)
//   flux.columns.length : 19

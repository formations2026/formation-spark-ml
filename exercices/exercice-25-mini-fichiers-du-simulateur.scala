// ================================================================================================
//  EXERCICE 25 - Mini : ce que le simulateur a déposé
//  Jour 3  ·  5 minutes  ·  niveau 1 sur 3  ·  lecture batch des fichiers JSON
// ================================================================================================
//  OBJECTIF : compter les fichiers déposés par le simulateur, puis les courses qu'ils contiennent, en lecture ordinaire (pas en flux).
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (2 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-25-mini-fichiers-du-simulateur.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Les fichiers du simulateur se terminent par .json : endsWith.
//    - Une lecture ordinaire de fichiers JSON : spark.read.json.
//
//  RÉPONSE : exercices/corriges/exercice-25-mini-fichiers-du-simulateur.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// 1. Combien de fichiers dans stream/courses ?
new java.io.File("stream/courses").list().count(_.____(".json"))
// 2. Combien de courses au total ? (lecture ordinaire, pas un flux)
spark.read.schema(schema).____("stream/courses").count()

// ----- ce que vous devez obtenir -----
//   fichiers : 30
//   courses : 14992

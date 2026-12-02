// ================================================================================================
//  EXERCICE 32 - Mini : le plan d'un flux, et son état
//  Jour 3  ·  5 minutes  ·  niveau 2 sur 3  ·  explain sur un flux, StateStoreSave
// ================================================================================================
//  OBJECTIF : afficher le plan d'une agrégation sur un flux et y repérer l'endroit où Spark garde ses compteurs entre deux paquets.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (1 trou dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-32-mini-plan-d-un-flux.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le plan s'affiche avec explain().
//    - L'opération qui enregistre l'état s'appelle StateStoreSave.
//
//  RÉPONSE : exercices/corriges/exercice-32-mini-plan-d-un-flux.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")

// ----- à compléter -----
// Le plan d'un comptage par zone sur le flux : chercher StateStoreRestore et StateStoreSave
flux.groupBy("PULocationID").count().____()

// ----- ce que vous devez obtenir -----
//   StateStoreRestore puis StateStoreSave, entre deux HashAggregate

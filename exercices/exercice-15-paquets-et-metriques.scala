// ================================================================================================
//  EXERCICE 15 - Combien de paquets ? Les métriques d'un flux
//  Jour 3  ·  12 minutes  ·  niveau 2 sur 3  ·  maxFilesPerTrigger, Trigger.AvailableNow, recentProgress
// ================================================================================================
//  OBJECTIF : régler la taille des paquets, puis lire dans les métriques de la requête combien de paquets ont été traités et combien de lignes chacun contenait.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-15-paquets-et-metriques.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le nombre de fichiers lus par paquet se règle avec maxFilesPerTrigger.
//    - Traiter tout ce qui est disponible, puis s'arrêter : Trigger.AvailableNow().
//    - L'historique des derniers paquets est dans recentProgress.
//    - Le nombre de lignes lues par un paquet s'appelle numInputRows.
//
//  RÉPONSE : exercices/corriges/exercice-15-paquets-et-metriques.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
val schema = spark.read.parquet("data/trips.parquet").schema
def vider(d: String) = new scala.reflect.io.Directory(new java.io.File(d)).deleteRecursively()
vider("exercices/out/cp15")

// ----- à compléter -----
// 1. Le flux : 5 fichiers par paquet (le simulateur en a déposé 30)
val flux5 = spark.readStream.schema(schema).option("____", 5).json("stream/courses")
// 2. Lire tout le flux sans rien écrire : le format noop ne garde rien, on mesure seulement
val q = (flux5.writeStream.format("noop").option("checkpointLocation", "exercices/out/cp15")
  .trigger(Trigger.____()).start())
q.awaitTermination()
// 3. Combien de paquets ? Combien de lignes dans chacun ?
q.____.length
q.recentProgress.map(_.____).mkString(" ")

// ----- ce que vous devez obtenir -----
//   q.recentProgress.length : 6
//   lignes par paquet : 2491 2498 2504 2496 2497 2506

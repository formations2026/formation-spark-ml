// ================================================================================================
//  EXERCICE 18 - Après une panne : reprendre sans doublon
//  Jour 3  ·  15 minutes  ·  niveau 3 sur 3  ·  checkpointLocation, reprise, exactly-once
// ================================================================================================
//  OBJECTIF : lancer deux fois la même requête avec le même checkpoint, et vérifier que la seconde ne relit rien et n'écrit aucun doublon.
//
//  AVANT : les fichiers du simulateur doivent être dans stream/courses (terminal 1, comme au TP 9) :
//      .venv\Scripts\python.exe scripts\stream_simulator.py courses --all --reset        (Windows)
//      .venv/bin/python scripts/stream_simulator.py courses --all --reset              (Linux, macOS)
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-18-checkpoint-reprise.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Le dossier où Spark note sa progression : checkpointLocation.
//    - Le nombre de lignes lues par paquet : numInputRows.
//    - Pour additionner une liste de nombres en Scala : sum.
//    - Pour compter les lignes d'un fichier relu : count().
//
//  RÉPONSE : exercices/corriges/exercice-18-checkpoint-reprise.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
spark.conf.set("spark.sql.shuffle.partitions", "4")   // 4 morceaux suffisent sur un poste (200 par défaut)
val schema = spark.read.parquet("data/trips.parquet").schema
val flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 10).json("stream/courses")
def vider(d: String) = new scala.reflect.io.Directory(new java.io.File(d)).deleteRecursively()
Seq("exercices/out/reprise", "exercices/out/cp18").foreach(vider)

// ----- à compléter -----
// 1. La requête : copier le flux en Parquet, en notant la progression dans un checkpoint
def lancer() = (flux.writeStream.format("parquet").option("path", "exercices/out/reprise")
  .option("____", "exercices/out/cp18")
  .trigger(Trigger.AvailableNow()).start())
// 2. Première exécution : combien de lignes lues ?
val q1 = lancer()
q1.awaitTermination()
q1.recentProgress.map(_.numInputRows).sum
// 3. On relance EXACTEMENT la même requête, comme après une panne : que reste-t-il à lire ?
val q2 = lancer()
q2.awaitTermination()
q2.recentProgress.map(_.____).____
// 4. Les fichiers écrits : aucune course en double ?
spark.read.parquet("exercices/out/reprise").____()

// ----- ce que vous devez obtenir -----
//   première exécution : 14992 lignes lues
//   seconde exécution : 0 ligne lue
//   fichiers écrits : 14992 courses, aucun doublon

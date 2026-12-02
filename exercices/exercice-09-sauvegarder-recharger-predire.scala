// ================================================================================================
//  EXERCICE 9 - Sauvegarder le modèle, le recharger, prédire
//  Jour 2  ·  10 minutes  ·  niveau 2 sur 3  ·  write, PipelineModel.load, toDF
// ================================================================================================
//  OBJECTIF : enregistrer le modèle de l'exercice 6 sur le disque, le relire, et lui faire estimer la durée de 3 courses inventées.
//
//  À FAIRE APRÈS L'EXERCICE 6, DANS LA MÊME SESSION spark-shell (il réutilise ses variables).
//
//  COMMENT FAIRE : remplacez chaque ____ par le bon mot (4 trous dans cet exercice).
//  Tant qu'il reste un ____, spark-shell affiche une erreur qui le cite : c'est normal.
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/exercice-09-sauvegarder-recharger-predire.scala
//  ou copiez-collez les lignes une par une après  scala>  (le mieux pour comprendre).
//
//  INDICES
//    - Un modèle s'enregistre avec write … save, et se relit avec load.
//    - Une petite liste devient un DataFrame avec toDF, en donnant les noms des colonnes.
//    - Le résultat du modèle est dans la colonne prediction.
//
//  RÉPONSE : exercices/corriges/exercice-09-sauvegarder-recharger-predire.scala
// ================================================================================================

// ----- déjà écrit pour vous : rien à modifier -----
import org.apache.spark.ml.PipelineModel

// ----- à compléter -----
// 1. Enregistrer le pipeline de l'exercice 6
modele.____.overwrite().save("exercices/out/modele_duree")
// 2. Le relire
val recharge = PipelineModel.____("exercices/out/modele_duree")
// 3. Trois courses inventées : (distance en miles, heure de départ)
val nouvelles = Seq((1.0, 8), (5.0, 18), (15.0, 3)).____("trip_distance", "heure")
// 4. Les durées estimées
(recharge.transform(nouvelles)
  .select(col("trip_distance"), col("heure"), round(col("____"), 1).as("minutes"))
  .show())

// ----- ce que vous devez obtenir -----
//   1.0 mile, départ à 8 h : 7.3 minutes
//   5.0 miles, départ à 18 h : 22.3 minutes
//   15.0 miles, départ à 3 h : 59.7 minutes

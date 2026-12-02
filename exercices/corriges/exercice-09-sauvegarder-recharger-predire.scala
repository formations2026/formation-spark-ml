// ================================================================================================
//  EXERCICE 9 (CORRIGÉ) - Sauvegarder le modèle, le recharger, prédire
//  Jour 2  ·  10 minutes  ·  niveau 2 sur 3  ·  write, PipelineModel.load, toDF
// ================================================================================================
//  OBJECTIF : enregistrer le modèle de l'exercice 6 sur le disque, le relire, et lui faire estimer la durée de 3 courses inventées.
//
//  À FAIRE APRÈS L'EXERCICE 6, DANS LA MÊME SESSION spark-shell (il réutilise ses variables).
//
//  LANCER : dans spark-shell, ouvert avec spark4 depuis le dossier du dépôt :
//      :load exercices/corriges/exercice-09-sauvegarder-recharger-predire.scala
// ================================================================================================

import org.apache.spark.ml.PipelineModel

// 1. Enregistrer le pipeline de l'exercice 6
modele.write.overwrite().save("exercices/out/modele_duree")
// 2. Le relire
val recharge = PipelineModel.load("exercices/out/modele_duree")
// 3. Trois courses inventées : (distance en miles, heure de départ)
val nouvelles = Seq((1.0, 8), (5.0, 18), (15.0, 3)).toDF("trip_distance", "heure")
// 4. Les durées estimées
(recharge.transform(nouvelles)
  .select(col("trip_distance"), col("heure"), round(col("prediction"), 1).as("minutes"))
  .show())

// ----- ce que vous devez obtenir -----
//   1.0 mile, départ à 8 h : 7.3 minutes
//   5.0 miles, départ à 18 h : 22.3 minutes
//   15.0 miles, départ à 3 h : 59.7 minutes

// ----- à comprendre -----
//   À faire dans la même session que l'exercice 6 : la variable modele doit exister.
//   Le dossier exercices/out/modele_duree contient tout le pipeline : l'assembleur et la régression.
//   Les colonnes de nouvelles portent exactement les noms utilisés à l'entraînement : trip_distance et heure.

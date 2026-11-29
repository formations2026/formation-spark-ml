# Méthode 1 – Windows : un script PowerShell qui installe tout

Pour Windows 10 ou 11. Le script installe ce qui manque (Java 17, Python 3.13, Git), récupère le dépôt,
installe Spark 4 dans un environnement isolé et vérifie le poste. Comptez 5 à 15 minutes.

Il ne modifie aucune variable système et ne touche pas à un Spark déjà présent sur le poste.

## Installer

1. Ouvrez **PowerShell** (touche Windows, tapez `powershell`, Entrée).
2. Copiez-collez cette ligne, puis Entrée :

```powershell
irm https://raw.githubusercontent.com/formations2026/formation-spark-ml/participants/jour1/installations/01-windows-powershell/installer-spark4.ps1 | iex
```

Si Windows ouvre une fenêtre pour autoriser l'installation de Java, Python ou Git : répondez **Oui**.

**Vous avez reçu le fichier `installer-spark4.ps1` (mail, clé USB) ?** Placez-le dans un dossier, ouvrez PowerShell
dans ce dossier, puis :

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\installer-spark4.ps1
```

La première ligne autorise les scripts **pour cette fenêtre seulement**.

## Ce que vous devez voir à la fin

```
  ✔ Python 3.13
  ✔ Java : ...
  ✔ PySpark 4.x
  ✔ spark-shell : Scala OK (Spark 4.x, Scala 2.13.x)
  ✔ SparkSession OK — Spark 4.x, count = 1,000,000
  ✔ Écriture / lecture Parquet
  ✔ Streaming + checkpoint

Tout est prêt pour la formation !

INSTALLATION REUSSIE.
```

La fenêtre est prête : tapez `spark-shell`.

## Les fois suivantes

Le plus simple, depuis n’importe quel dossier, dans PowerShell : le lanceur ouvre `spark-shell` en **forçant Spark 4**.

```powershell
C:\formation\formation-spark-ml\spark4.ps1
```

> **Ne tapez jamais `spark-shell` seul dans un terminal ordinaire** : si un ancien Spark est installé sur le poste, c’est lui qui démarre
> (bannière « version 3.x », « Scala version 2.12 »), sans message d’erreur. Dans ce cas : `:quit`, puis le lanceur.

Pour préparer le terminal sans lancer spark-shell (par exemple avant `python scripts\check_env.py`) :

```powershell
cd C:\formation\formation-spark-ml
.\jour1\installations\01-windows-powershell\ouvrir-terminal-spark4.ps1
spark-shell
```

## Options

| Option | Par défaut | Exemple |
|---|---|---|
| `-Dossier` | `C:\formation` | `.\installer-spark4.ps1 -Dossier D:\cours` (sans espace ni accent) |
| `-Branche` | `participants` | `.\installer-spark4.ps1 -Branche main` |

## En cas de problème

| Message | Que faire |
|---|---|
| `[ECHEC] ... n'est pas disponible` juste après une installation | Fermez la fenêtre, ouvrez un nouveau PowerShell, relancez le script : il reprend où il s'était arrêté. |
| `winget n'existe pas sur ce poste` | Installez Java, Python et Git à la main (guide `docs/guide-installation-pas-a-pas.docx`), puis relancez. |
| `pip install a echoue` | Proxy ou pare-feu : essayez un autre réseau, ou prévenez le formateur. |
| « l'exécution de scripts est désactivée » | Tapez d'abord `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass`. |
| À la fermeture (`:quit`) : `ERROR ShutdownHookManager … Failed to delete` | Message connu de Spark sous Windows (un dossier temporaire reste verrouillé). Sans conséquence : ignorez-le. |
| Une ligne ✘ à la vérification | Envoyez le contenu de la fenêtre au formateur. |

Le TP 3 (cluster) lance un script `bash` : ce jour-là, utilisez la méthode 2 (WSL2) ou la méthode 3 (Docker).

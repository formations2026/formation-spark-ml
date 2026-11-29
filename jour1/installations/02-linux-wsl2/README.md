# Méthode 2 – Linux et WSL2 : un script bash qui installe tout

Pour **Ubuntu**, **Debian** et **WSL2** (Ubuntu dans Windows). C'est la méthode la plus fiable : Spark est conçu
pour Linux, et le TP 3 (cluster) fonctionne tel quel. Comptez 5 à 15 minutes.

## Vous êtes sous Windows : installer WSL2 d'abord (une seule fois)

1. Ouvrez PowerShell **en tant qu'administrateur** (clic droit › Exécuter en tant qu'administrateur) :

```powershell
wsl --install
```

2. **Redémarrez** l'ordinateur. Une fenêtre Ubuntu s'ouvre : choisissez un nom d'utilisateur et un mot de passe.
3. Continuez ci-dessous, **dans la fenêtre Ubuntu**.

## Installer

Copiez-collez cette ligne dans le terminal, puis Entrée (votre mot de passe peut être demandé) :

```bash
curl -fsSL https://raw.githubusercontent.com/formations2026/formation-spark-ml/participants/jour1/installations/02-linux-wsl2/installer-spark4.sh | bash
```

Si `curl` est absent : `sudo apt install -y curl`, puis recommencez.

**Vous avez reçu le fichier `installer-spark4.sh` ?**

```bash
bash installer-spark4.sh
```

Le script installe ce qui manque (Java 17, Python 3, Git), clone le dépôt dans `~/formation/formation-spark-ml`,
installe Spark 4 dans un environnement isolé (`.venv`) et lance la vérification. Il ne modifie pas votre `~/.bashrc`.

## Ce que vous devez voir à la fin

```
  ✔ spark-shell : Scala OK (Spark 4.x, Scala 2.13.x)
  ✔ SparkSession OK — Spark 4.x, count = 1,000,000
  ✔ Écriture / lecture Parquet
  ✔ Streaming + checkpoint

Tout est prêt pour la formation !

INSTALLATION RÉUSSIE.
```

## Travailler

Le plus simple : le lanceur ouvre `spark-shell` en **forçant Spark 4**, quel que soit le Spark déjà installé sur le poste.

```bash
bash ~/formation/formation-spark-ml/spark4.sh
```

Pour préparer le terminal sans lancer spark-shell :

```bash
cd ~/formation/formation-spark-ml
source jour1/installations/02-linux-wsl2/ouvrir-terminal-spark4.sh
spark-shell
```

La Spark UI s'ouvre dans votre navigateur habituel : `http://localhost:4040` (sous WSL2 aussi).

Pour éditer les fichiers avec VS Code depuis WSL2 : installez l'extension **WSL** dans VS Code, puis tapez `code .`
dans le dossier du dépôt.

## Options

```bash
DOSSIER=~/cours BRANCHE=main bash installer-spark4.sh
```

## En cas de problème

| Message | Que faire |
|---|---|
| `Ce script est prévu pour Ubuntu, Debian et WSL2` | Autre système (macOS, Fedora…) : suivez `docs/guide-installation-pas-a-pas.docx`. |
| `apt-get update a échoué` ou `pip install a échoué` | Proxy ou pare-feu : essayez un autre réseau, ou prévenez le formateur. |
| Une ligne ✘ à la vérification | Envoyez le contenu du terminal au formateur. |
| Sous WSL2, tout est très lent | Le dépôt doit être dans votre dossier Linux (`~/formation`), pas dans `/mnt/c/...`. |

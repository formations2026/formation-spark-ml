# Méthode 3 – Docker Desktop : rien à installer, sauf Docker

Java, Python et Spark 4 sont dans un conteneur. Sur votre poste, il ne faut que **Docker Desktop** et le dépôt.
À choisir si vous ne pouvez pas ou ne voulez pas installer Java et Python (Windows, macOS ou Linux).

Il faut 8 Go de mémoire sur le poste, dont au moins 4 Go alloués à Docker.

## 1. Installer Docker Desktop (une seule fois)

1. Téléchargez Docker Desktop sur `https://www.docker.com/products/docker-desktop/` et installez-le
   (sous Windows, gardez l'option **Use WSL 2**).
2. Lancez **Docker Desktop** et attendez que l'icône de la baleine indique « Engine running ».
3. Vérifiez dans un terminal :

```bash
docker --version
docker compose version
```

## 2. Récupérer le dépôt

Avec Git :

```bash
git clone -b participants https://github.com/formations2026/formation-spark-ml.git
cd formation-spark-ml
```

Sans Git : sur la page GitHub du dépôt, bouton **Code › Download ZIP**, puis décompressez.

## 3. Construire l'image (une seule fois, 5 à 10 minutes)

```bash
cd jour1/installations/03-docker-desktop
docker compose build
```

## 4. Vérifier

```bash
docker compose run --rm spark python scripts/check_env.py
```

Vous devez lire, à la fin : `Tout est prêt pour la formation !`

## 5. Travailler

Toujours depuis le dossier `jour1/installations/03-docker-desktop` :

```bash
docker compose run --rm --service-ports spark spark-shell
```

Vous obtenez l'invite `scala>`, à la racine du dépôt : `:load jour1/TP1_premier_contact.scala` fonctionne tel quel.

- **Vos fichiers restent sur votre poste** : éditez-les avec VS Code comme d'habitude, le conteneur voit vos
  modifications immédiatement. Les résultats (`out/`) apparaissent aussi dans le dépôt de votre poste.
- **Spark UI** : `http://localhost:4040` dans votre navigateur.
- **Quitter** : `:quit`. Le conteneur est supprimé, vos fichiers restent.

Pour un terminal Linux dans le conteneur (lancer un script Python, le simulateur de flux du jour 3…) :

```bash
docker compose run --rm --service-ports spark bash
```

## En cas de problème

| Message | Que faire |
|---|---|
| `Cannot connect to the Docker daemon` ou `dockerDesktopLinuxEngine` | Docker Desktop n'est pas lancé : démarrez-le et attendez « Engine running ». |
| `port is already allocated` (4040) | Un autre `spark-shell` tourne déjà : fermez-le, ou retirez `--service-ports`. |
| La construction échoue sur `pip install` | Proxy ou pare-feu : essayez un autre réseau, ou prévenez le formateur. |
| Le conteneur s'arrête, « Killed » | Mémoire insuffisante : Docker Desktop › Settings › Resources, montez à 4 Go ou plus. |

Le TP 3 a son propre `docker-compose.yml` (cluster Spark + HDFS) dans `jour1/TP3_cluster/` : il fonctionne
avec le même Docker Desktop.

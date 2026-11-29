# Installer l'environnement de la formation : 3 méthodes

Choisissez **une** méthode. Toutes donnent le même résultat : `spark-shell` en **Spark 4** (Scala 2.13),
le dépôt sur votre poste, et la vérification `check_env.py` au vert.

| Méthode | Pour qui | Ce que vous faites | Dossier |
|---|---|---|---|
| **1 – Windows, script PowerShell** | Windows 10 / 11, le plus rapide | Une ligne à coller dans PowerShell | [01-windows-powershell](01-windows-powershell/) |
| **2 – Linux et WSL2, script bash** | Ubuntu, Debian, ou Windows avec WSL2 – le plus fiable | Une ligne à coller dans le terminal | [02-linux-wsl2](02-linux-wsl2/) |
| **3 – Docker Desktop** | Vous ne voulez rien installer d'autre que Docker (Windows, macOS, Linux) | Trois commandes `docker compose` | [03-docker-desktop](03-docker-desktop/) |

Vous préférez tout faire à la main, étape par étape, ou vous êtes sous macOS sans Docker ?
Suivez le guide [docs/guide-installation-pas-a-pas.docx](../../docs/guide-installation-pas-a-pas.docx).

## Laquelle choisir ?

- **Windows, et vous voulez démarrer vite** : méthode 1.
- **Windows, et vous voulez faire le TP 3 (cluster) sans souci** : méthode 2 avec WSL2, ou méthode 3.
- **Poste d'entreprise verrouillé, mais Docker autorisé** : méthode 3.
- **Linux** : méthode 2.
- **macOS** : méthode 3, ou le guide pas à pas.

Les trois méthodes peuvent cohabiter sur un même poste : aucune ne modifie de variable système.

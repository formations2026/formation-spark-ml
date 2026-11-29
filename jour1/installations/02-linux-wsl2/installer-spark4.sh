#!/usr/bin/env bash
# Installation automatique – Formation Spark 4 & Machine Learning
# Pour Ubuntu, Debian et WSL2 (Ubuntu dans Windows).
#
#   bash installer-spark4.sh
#   DOSSIER=~/cours BRANCHE=participants bash installer-spark4.sh
#
# Installe ce qui manque (Java 17, Python 3, Git) avec apt, récupère le dépôt, installe Spark 4 dans un
# environnement isolé (.venv) et vérifie le poste. Ne modifie ni ~/.bashrc ni aucune variable système.
set -u
DOSSIER="${DOSSIER:-$HOME/formation}"
BRANCHE="${BRANCHE:-participants}"
DEPOT="${DEPOT:-https://github.com/formations2026/formation-spark-ml.git}"

titre() { printf '\n\033[36m=== %s ===\033[0m\n' "$1"; }
ok()    { printf '  \033[32m[OK]\033[0m %s\n' "$1"; }
echec() { printf '\n  \033[31m[ÉCHEC]\033[0m %s\n\nInstallation interrompue. Envoyez le contenu de ce terminal au formateur.\n' "$1"; exit 1; }

echo
echo "Formation Spark 4 & Machine Learning – installation automatique"
echo "Durée : 5 à 15 minutes selon votre connexion."

command -v apt-get >/dev/null 2>&1 || echec "Ce script est prévu pour Ubuntu, Debian et WSL2 (apt). Sur un autre système : suivez docs/guide-installation-pas-a-pas.docx."
SUDO=""; [ "$(id -u)" -ne 0 ] && SUDO="sudo"

version_java() {
  command -v java >/dev/null 2>&1 || { echo 0; return; }
  java -version 2>&1 | awk -F'"' '/version/ { split($2, v, "."); print (v[1] == 1 ? v[2] : v[1]); exit }'
}
python_ok() { python3 -c 'import sys, venv, ensurepip; sys.exit(0 if sys.version_info[:2] >= (3, 10) else 1)' >/dev/null 2>&1; }

titre "1/6  Java, Python et Git"
besoin_java=0; paquets=""
j="$(version_java)"; [ "${j:-0}" -ge 17 ] 2>/dev/null || besoin_java=1
python_ok || paquets="$paquets python3 python3-venv python3-pip"
command -v git >/dev/null 2>&1 || paquets="$paquets git"
if [ "$besoin_java" -eq 1 ] || [ -n "$paquets" ]; then
  echo "  Installation des outils manquants avec apt (votre mot de passe peut être demandé)…"
  $SUDO apt-get update -qq || echec "apt-get update a échoué (réseau, proxy ?)."
  if [ "$besoin_java" -eq 1 ]; then
    DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq openjdk-17-jdk-headless \
      || DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq openjdk-21-jdk-headless \
      || echec "Impossible d'installer Java 17 ou 21 avec apt."
  fi
  if [ -n "$paquets" ]; then
    # shellcheck disable=SC2086
    DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq $paquets || echec "L'installation de :$paquets a échoué."
  fi
fi
j="$(version_java)"; [ "${j:-0}" -ge 17 ] 2>/dev/null || echec "Java 17 ou plus est introuvable après l'installation."
python_ok || echec "Python 3.10 ou plus (avec le module venv) est introuvable après l'installation."
command -v git >/dev/null 2>&1 || echec "Git est introuvable après l'installation."
ok "Java $j, $(python3 --version), $(git --version)"

titre "2/6  Dépôt de la formation"
mkdir -p "$DOSSIER" || echec "Impossible de créer $DOSSIER"
RACINE="$DOSSIER/formation-spark-ml"
if [ -d "$RACINE/.git" ]; then
  echo "  Le dépôt existe déjà : mise à jour."
  git -C "$RACINE" pull --ff-only
else
  git clone -b "$BRANCHE" "$DEPOT" "$RACINE" || echec "Le clonage a échoué (réseau, proxy ?)."
fi
[ -f "$RACINE/requirements.txt" ] || echec "Le dépôt est incomplet dans $RACINE."
ok "Dépôt : $RACINE"

titre "3/6  Spark 4 dans un environnement isolé (.venv) – le plus long"
cd "$RACINE" || echec "Dossier $RACINE inaccessible."
[ -x .venv/bin/python ] || python3 -m venv .venv || echec "La création de l'environnement .venv a échoué."
.venv/bin/python -m pip install --disable-pip-version-check -q -r requirements.txt || echec "pip install a échoué (proxy, pare-feu ?)."
v="$(.venv/bin/python -c 'import pyspark; print(pyspark.__version__)')"
case "$v" in 4.*) ok "Spark $v installé" ;; *) echec "Version de Spark inattendue : $v" ;; esac

titre "4/6  Réglages du terminal"
# shellcheck disable=SC1091
. "$RACINE/.venv/bin/activate"
SPARK_HOME="$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')"; export SPARK_HOME
export SPARK_LOCAL_HOSTNAME=localhost
ok "SPARK_HOME = $SPARK_HOME"

titre "5/6  Vérification complète (1 à 2 minutes, les lignes WARN sont normales)"
python scripts/check_env.py
code=$?

titre "6/6  Résultat"
if [ "$code" -eq 0 ]; then
  printf '\033[32mINSTALLATION RÉUSSIE.\033[0m\n\n'
  echo "Pour travailler, dans chaque nouveau terminal :"
  echo "    cd $RACINE"
  echo "    source jour1/installations/02-linux-wsl2/ouvrir-terminal-spark4.sh"
  echo "    spark-shell"
else
  echo "L'installation est faite, mais la vérification signale un problème (lignes ✘)."
  echo "Envoyez le contenu de ce terminal au formateur."
  exit 1
fi

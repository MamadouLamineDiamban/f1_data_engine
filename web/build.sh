#!/usr/bin/env bash
# Assemble le site statique publié (Cloudflare Pages) dans _site :
# index.html = tableau de bord JAMBAR F1, course.html = analyse d'une course.
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf _site
mkdir -p _site/data
find web/data -maxdepth 1 -name '*.js' ! -name 'lang-xx.js' -exec cp {} _site/data/ \;
cp web/stats.html _site/index.html
cp -r web/icons _site/icons
cp -r web/vendor _site/vendor
cp web/manifest.webmanifest _site/
sed 's/href="stats.html"/href="index.html"/' web/index.html > _site/course.html
echo "site assemblé : $(find _site -type f | wc -l) fichiers, $(du -sh _site | cut -f1)"

#!/usr/bin/env bash
# Assembles the site that goes live into _site/: the tracked files of HEAD,
# minus dot-paths (.github, .claude, .firebaserc...). functions/ stays: the
# app loads functions/dailyCore.js in the browser. Used by the GitHub Pages
# job (CI) and by Firebase Hosting ("predeploy" in firebase.json), so both
# serve exactly the same files.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
rm -rf _site
mkdir _site
git archive HEAD | tar -x -C _site
find _site -mindepth 1 -name '.*' -prune -exec rm -rf {} +
for f in index.html CNAME js/version.js script.js service-worker.js firebase-init.js functions/dailyCore.js data/agri-facts.json manifest.webmanifest; do
    test -f "_site/$f" || { echo "missing $f"; exit 1; }
done
if ! git diff --quiet HEAD; then
    echo "note: uncommitted changes are NOT in _site (it is built from HEAD)"
fi
echo "_site ready: $(find _site -type f | wc -l) files, $(grep -oE "v[0-9]+\.[0-9]+\.[0-9]+" _site/js/version.js | head -1)"

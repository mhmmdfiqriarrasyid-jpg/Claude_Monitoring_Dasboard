#!/usr/bin/env bash
# Assembles the site that goes live into _site/ from the tracked files of
# HEAD. Used by the GitHub Pages job (CI) and by Firebase Hosting ("predeploy"
# in firebase.json), so both serve exactly the same files.
#
# Since the hosting migration phase 0 (Dec 2026): an ALLOWLIST. Until then every tracked file except dot-paths went
# live: firestore.rules, storage.rules, README, CLAUDE.md, docs/, tests/,
# scripts/ and all of functions/. Only what the browser loads is published
# now. A new file the app needs goes in SITE_PATHS below;
# tests/site_build_test.js fails when a service-worker or index.html path is
# missing from _site, or when an internal file slips in.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

SITE_PATHS=(
    index.html
    CNAME
    manifest.webmanifest
    service-worker.js
    style.css
    logo.png
    script.js
    firebase-init.js
    bast.js
    calendar.js
    projects.js
    tickets.js
    weeklyreport.js
    tables.js
    models3d.js
    models3d-viewer.js
    models3d-frame.html
    js
    vendor
    icons
    data
    report-assets
    templates
    # The daily report's numbers and slides run in the browser too; nothing
    # else in functions/ is published.
    functions/dailyCore.js
)

rm -rf _site
mkdir _site
git archive HEAD -- "${SITE_PATHS[@]}" | tar -x -C _site
find _site -mindepth 1 -name '.*' -prune -exec rm -rf {} +
for f in index.html CNAME js/version.js script.js service-worker.js firebase-init.js functions/dailyCore.js data/agri-facts.json manifest.webmanifest; do
    test -f "_site/$f" || { echo "missing $f"; exit 1; }
done
if ! git diff --quiet HEAD; then
    echo "note: uncommitted changes are NOT in _site (it is built from HEAD)"
fi
echo "_site ready: $(find _site -type f | wc -l) files, $(grep -oE "v[0-9]+\.[0-9]+\.[0-9]+" _site/js/version.js | head -1)"

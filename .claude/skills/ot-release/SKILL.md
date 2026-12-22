---
name: ot-release
description: Use before committing and pushing an app change in this repo - version bump, service worker, code map, tests - and before telling the owner a change is live.
---

# OT Dashboard: release checklist

## Before the commit
1. Bump `APP_VERSION` (`js/version.js`) and `CACHE_NAME` (`service-worker.js`) together. Patch for
   small changes, minor for features. No bump for workflow-only, docs-only or `.claude/` changes;
   the daily sugarcane fact never bumps.
2. New `js/*.js` part: first line `// @part <name> — <what>`, last line `__otPartLoaded('<name>');`,
   add it to `CORE` and `NETWORK_FIRST_PATHS` in `service-worker.js`, then run
   `node scripts/split-check.js`. Moving code into a part is its own verbatim commit
   (`node scripts/split-check.js --against HEAD`).
3. If files moved or a feature or collection was added, update `docs/CODEMAP.md` (once it is on the
   branch, `tests/split_test.js` enforces it).
3b. UI changed: tidy and check it visually first (CLAUDE.md "UI: tidy it before handing it over") —
   desktop and phone screenshots of every state, app components only, no text symbols on buttons.
4. Fresh container: `npm install`, and `npm ci` inside `functions/`, before testing; otherwise some
   suites fail with "tidak ada ringkasan".
5. `PORT=8797 npm test`, through the `runner` agent. All must pass before a push. After a failure,
   re-run only the failing suite while fixing.
6. Rules changed too: follow the `ot-rules-deploy` skill.

## After the push
- CI publishes only after the tests pass (about 6-8 minutes), and the `release-gate` job publishes at
  most one release per day (Asia/Jayapura). Read the run summary before saying a change is live:
  "Not published: a release already went out today" means it goes live with the next day's first
  release.
- Urgent fix: `workflow_dispatch` with `publish_now`, only with the owner's explicit OK in the thread.
- Tell the owner to check the version number in the bottom-right corner of the page. If it does not
  change, an old service worker still holds the files (DevTools → Application → Service Workers →
  Unregister, then reload once).

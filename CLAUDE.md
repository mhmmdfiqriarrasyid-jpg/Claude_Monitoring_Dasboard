# Working notes for Claude — OT Dashboard

## Code map — read first
- `docs/CODEMAP.md` maps every feature to its file, what still lives in script.js, Firestore
  collections, Storage paths and localStorage keys. Open the file it names instead of searching.
- Update it in the same commit whenever a file or part is added, moved or removed, or a collection,
  Storage path or localStorage key is added. `tests/split_test.js` fails if a script in index.html
  is missing from it.

## Talking with the owner
- The owner writes Indonesian; answer in Indonesian. The app's UI text stays English.
- **Commands for the owner (Cloud Shell, terminal, Console steps): one command per code block,
  numbered, all sent in the same message.** Never chain them with `&&` in one block. Say what a
  successful result looks like after each, and what to answer to any prompt.
- Never use or repeat credentials, passwords or secret keys the owner pastes in chat. Only the
  public reCAPTCHA site key belongs in code.
- When `firestore.rules` or `storage.rules` changes, give the owner the Cloud Shell steps in README
  ("Firestore & Storage rules — deploy lewat CLI"): `node scripts/rules-diff.js`, then
  `firebase deploy --only firestore:rules,storage`, then the diff again. No more Console paste.

## UI: tidy it before handing it over (owner's standing rule, 2026-12-23)
- Every new or changed screen is tidied and checked visually before the PR, without being asked:
  screenshots at desktop (1366 px) and phone (390 px) width, every tab and state (empty, filled,
  result, error), with real-length data (long file names, many items).
- Use the app's own pieces, never browser defaults or text symbols: icon buttons = `.btn-icon` with a
  Font Awesome icon (`fa-arrow-left`, `fa-rotate-right`, `fa-trash`, `fa-xmark`…), selects =
  `.form-select` (`--sm`), text inputs = `.form-input`, native checkbox/radio/range get
  `accent-color: var(--primary)`. No `&larr;`, `&times;`, `↻` as button labels.
- Check: icons centred and the same size, one primary button per step, nothing overflowing or cut
  off on a phone, spacing matching neighbouring pages. Fix what the screenshots show, then hand over.

## Versioning
- Semver: patch for small changes, minor for features.
- Always bump `APP_VERSION` (js/version.js) and `CACHE_NAME` (service-worker.js) together.
- At most one release a day (since 2.51.11): CI job `release-gate` publishes only the first green
  push of the day (Asia/Jayapura); later pushes go live with the next day's first push. So a
  merged change may not be live yet: check the run summary before telling the owner it is live.
  Urgent fix: workflow_dispatch on the working branch with `publish_now` (the owner, or
  `gh api -X POST repos/{owner}/{repo}/actions/workflows/tests.yml/dispatches -f ref=<branch> -f inputs[publish_now]=true`
  only with the owner's OK).

## script.js is split into parts (since 2.51.3)
- script.js is the core; parts of it live in `js/*.js`, loaded right after it as classic scripts
  (`<script src="js/x.js" data-part="x">`), all sharing one global scope. Plan:
  https://claude.ai/artifact/M6P7kKDtuwV5iq4mq2vU72
- A part starts with `// @part <name> — <what>` and its LAST line is `__otPartLoaded('<name>');`.
  A new part also goes into service-worker.js `CORE` and `NETWORK_FIRST_PATHS`.
- Never declare a top-level name that another app script already declares, and never use, at load
  time, a name from a file that loads later (wrap it in a function or DOMContentLoaded).
  `node scripts/split-check.js` checks both; `tests/split_test.js` runs it in the suite.
- Moving code into a part is its own commit, verbatim, nothing else changed. Prove it with
  `node scripts/split-check.js --against HEAD` before committing.

## Tests
- Full suite: `PORT=8797 npm test` (all must pass before a push).
- Single suite: `BASE_URL=http://localhost:8811 node tests/<name>.js` with a local
  `python3 -m http.server 8811` running.
- Rules: run `tests/rules_test.js` in the Firestore emulator; Storage rules with
  `tests/storage_rules_test.js` (see README).

## Model per job (cheap for light work, strong for heavy work)
Agents in `.claude/agents/`, each with its own model. Hand work to them instead of doing it in the
main session when it fits:
- `runner` (Haiku): run test suites and report the FAIL lines. Use it for every routine test run.
- `explorer` (Haiku): find code, list callers, summarise files or logs. Read-only.
- `reviewer` (Opus): security rules, data-loss risks, adversarial review, feature design. Read-only.
Keep in the main session (or `reviewer`): anything touching firestore.rules / storage.rules, photo
and data paths, money or access. Never let a cheap agent edit those. A cheap agent's finding that
leads to a change is checked before acting on it.

## Skills in `.claude/skills/`
- Project workflows: `ot-rules-deploy`, `ot-release`, `ot-pr-merge-order`. Keep them in step when
  the workflow they describe changes.
- Vendored (instructions only, no scripts): `firebase-security-rules-auditor`,
  `systematic-debugging`, `verification-before-completion`, `differential-review`. Source, commit,
  licence and local changes are in each folder's `UPSTREAM.md`. Read a new external skill in full
  before adding it; never add one that runs scripts or hooks without the owner's OK.

## Cloud Functions
- Code in `functions/`; the owner deploys from Cloud Shell (`functions/README.md`).

## Daily sugarcane fact (scheduled task, every morning ~05:00 WIT)
Adds ONE fact to `data/agri-facts.json`, shown on the Dashboard card "Sugarcane knowledge".
1. Work on branch `claude/build-monitoring-dashboard-uok4y` (`git fetch origin <branch>` then
   `git checkout -B <branch> origin/<branch>`). If today's date (Asia/Jayapura) already has a fact,
   stop — at most one per day.
2. Pick a sugarcane topic not already covered (compare `term` and `text` of every fact): cultivation,
   varieties, pests & diseases, nutrients & soil, irrigation, harvest & ripening, mill & by-products,
   machinery, precision agriculture. General knowledge, useful to field teams.
3. Source rules — the fact must be stated by the source:
   - Allowed: FAO, P3GI, Kementan / Ditjenbun / BRIN (*.go.id), universities (*.ac.id, *.edu and other
     universities), peer-reviewed journals (DOI, Garuda, ScienceDirect, Springer, MDPI, PMC),
     sugarcane research bodies (SASRI, SRA/BSES, ISSCT, LSU AgCenter, TNAU, ICAR-SBI), government
     agencies (EPA, USDA, DPIRD…).
   - Never: Wikipedia or any wiki, blogs, news, social media, vendor/marketing pages, AI summaries.
   - Verify with WebSearch (and WebFetch when the network allows): the claim and the URL must appear
     in the results. If nothing can be verified, add nothing that day.
4. Write it like the others: `term` (≤ 80), `text` in Indonesian, 1–3 sentences (≤ 400 chars),
   `source` = institution — title (≤ 120), `url` https, `addedAt` = today (YYYY-MM-DD, WIT),
   `id` = short kebab-case, unique. Append to `facts`; keep the file's 2-space JSON style.
5. Run `node tests/agri_bank_test.js` (must pass), then commit
   "Daily sugarcane fact: <term>" with the attribution lines and push to the branch.
   Do not touch any other file; do not bump the app version.

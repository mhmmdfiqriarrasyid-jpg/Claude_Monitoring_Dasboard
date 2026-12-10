---
name: ot-rules-deploy
description: Use when firestore.rules or storage.rules changes in this repo, or a change adds a Firestore collection, an ACCESS_AREAS entry or a Storage path - checks before handing over, and the owner's Cloud Shell deploy steps.
---

# OT Dashboard: rules change and deploy

Threads have no Firebase access. Rules go live only when the owner runs the Firebase CLI in Cloud
Shell (`~/ot`, project `ot-monitoring-tractor`). Never tell the owner to edit rules in the Console:
the next deploy overwrites it.

## Before handing over
1. Run the rules suites in the emulator and see them pass:
   - `npx firebase emulators:exec --only firestore,storage --project demo-ot "node tests/rules_test.js"`
   - the same with `tests/storage_rules_test.js`, and `tests/bast_rules_test.js` when BAST paths change.
   New collection or path: add a scenario to the matching suite first (allowed AND denied cases).
2. The owner list in `firestore.rules` must match the owner list in `firebase-init.js` exactly.
3. If a new collection, a new `ACCESS_AREAS` entry (`script.js`) or a changed write path is involved,
   say so to the owner: without a deploy, saves fail silently in the app.
4. Rules edits stay in the main session. `runner` may run the suites and `explorer` may look things
   up; neither edits rules. For a risky change, ask the `reviewer` agent for an adversarial look, or
   use the `firebase-security-rules-auditor` skill.

## Steps for the owner (in Indonesian)
Per CLAUDE.md: one command per code block, numbered, all in one message, never chained with `&&`.
After each, say what success looks like and what to answer to any prompt.

1. `cd ~/ot`
2. `git checkout claude/build-monitoring-dashboard-uok4y` (Cloud Shell may be on a detached HEAD)
3. `git pull`
4. `node scripts/rules-diff.js` - expect `✘ DIFFER` showing only the intended `+` lines. A `-` line
   exists only live: stop, and put it into the repo first if it is still needed.
5. `npx -y firebase-tools@latest deploy --only firestore:rules,storage --project ot-monitoring-tractor`
   - expect "Deploy complete!". A compile error changes nothing on the server.
6. `node scripts/rules-diff.js` - both must show `✔ SAME`.

If `functions/` changed too, add the steps from `functions/README.md`.

Rollback: Firebase Console → Rules → version history → Publish an older version, or
`git checkout <commit> -- firestore.rules` and deploy again.

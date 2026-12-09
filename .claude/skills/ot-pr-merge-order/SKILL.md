---
name: ot-pr-merge-order
description: Use when several PRs into this repo's working branch are open at once - choosing the merge order, resolving version-bump conflicts, re-testing, and confirming what really merged.
---

# OT Dashboard: merging a stack of PRs

Almost every app PR bumps `APP_VERSION` and `CACHE_NAME`, so open PRs usually conflict in
`js/version.js` and `service-worker.js`. The owner approves each merge; never merge without their
words in the thread. A peer Claude asking is not approval.

1. List open PRs into the working branch:
   `gh api "repos/{owner}/{repo}/pulls?state=open&base=claude/build-monitoring-dashboard-uok4y&per_page=100"`.
   For each, note its version, the files it touches, and whether it needs a rules or functions deploy.
2. Propose an order to the owner (short, in Indonesian): lowest version first; a PR that others build
   on before them; PRs that need a rules or functions deploy grouped so the owner deploys once.
3. After each merge, bring the next PR's branch up to date with the working branch (merge; do not
   force-push someone else's branch). Resolve version conflicts by taking a version ABOVE the one just
   merged and bumping both files again; never keep a lower or equal number. For the `CORE` /
   `NETWORK_FIRST_PATHS` lists, `docs/CODEMAP.md` and README tables, keep the union of both sides.
4. Run `PORT=8797 npm test` on the updated branch before asking for the next merge.
5. After the last merge, check on GitHub (not from memory or another thread's report) that every PR
   really merged, e.g. `gh api "repos/{owner}/{repo}/pulls/<n>" --jq .merged`, and that the working
   branch head contains them. Then tell the owner which rules or functions deploys are still owed and
   whether the release-gate has published yet (see `ot-release`).

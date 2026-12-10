# systematic-debugging: source and local changes

Copied from https://github.com/obra/superpowers (Jesse Vincent), `skills/systematic-debugging/`,
commit 22f0b46 (2026-11-03), MIT licence (see `LICENSE` in this folder).

Copied: `SKILL.md`, `root-cause-tracing.md`, `defense-in-depth.md`, `condition-based-waiting.md`.
Not copied: `find-polluter.sh` (a script) and `condition-based-waiting-example.ts` (TypeScript
example from another project). Only this skill and `verification-before-completion` are installed,
not the Superpowers plugin or its session-start hook.

Local changes, to re-apply when updating:
1. `SKILL.md` Phase 4: the pointer to `superpowers:test-driven-development` (not installed) now says
   to add a failing suite in `tests/`; `superpowers:verification-before-completion` is renamed to
   the local `verification-before-completion`.
2. `root-cause-tracing.md`: the `find-polluter.sh` instructions are replaced by running the suites
   one at a time.
3. `condition-based-waiting.md`: the pointer to the `.ts` example is replaced by a note on this
   repo's Playwright waits.

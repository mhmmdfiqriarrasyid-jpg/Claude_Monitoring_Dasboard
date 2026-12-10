# differential-review: source and local changes

Copied from https://github.com/trailofbits/skills (Trail of Bits),
`plugins/differential-review/skills/differential-review/`, commit 149d7b2 (2026-11-12),
plugin version 1.1.4. Licence CC-BY-SA-4.0 (see `LICENSE` in this folder): the files here,
including the local note, stay under that licence and keep this attribution.

Copied: `SKILL.md`, `methodology.md`, `adversarial.md`, `reporting.md`, `patterns.md`.
Not copied: `agents/openai.yaml`, `assets/` (logo), the plugin's `adversarial-modeler` agent and
`/diff-review` command.

Local change, to re-apply when updating: `SKILL.md` has an "In this repo" note under the title
(missing agent and skills, `gh api` instead of `gh pr view`, report written outside the repo, this
app's high-risk areas).

Also considered from the same repo and not copied: `insecure-defaults` is now a command plus a
35 KB Node workflow script (`workflows/audit.js`), not a plain instructions skill.

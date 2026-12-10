# firebase-security-rules-auditor: source and local changes

Copied from https://github.com/firebase/agent-skills (Google's official Firebase agent skills),
`skills/firebase-security-rules-auditor/SKILL.md`, commit c95b901 (2026-12-07), Apache-2.0
licence (see `LICENSE` in this folder).

Copied verbatim, no local changes. It is instructions only (no scripts). Its References section
points to official firebase.google.com docs (`llms.txt`); reading those is optional.

Deliberately not copied from the same repo:
- `firestore-rules-creation`: written for new projects. It requires rewriting `firestore.rules` into
  its own structure (data-model header, validator functions everywhere), which would fight this
  repo's existing, tested rules.
- `firebase-firestore`: about provisioning databases and SDK setup through the Firebase CLI
  (it may create a new Enterprise database). Threads here have no Firebase access.
- The Firebase plugin/MCP server: needs Firebase credentials this repo's sessions don't have.

Update: copy the file again from the repo above and change the commit here.

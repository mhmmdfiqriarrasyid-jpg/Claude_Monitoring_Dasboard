#!/usr/bin/env node
// Compares the security rules that are LIVE in Firebase with the files in this repo.
// Run from the repo root in Google Cloud Shell (signed in as the project owner):
//   node scripts/rules-diff.js
// Exit code: 0 = live equals repo, 1 = different, 2 = could not check.
// Read-only: it only GETs from the Firebase Rules API, it never changes anything.
'use strict';
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFileSync, spawnSync } = require('child_process');

const PROJECT = process.env.FIREBASE_PROJECT || 'ot-monitoring-tractor';
const BUCKET = process.env.FIREBASE_BUCKET || `${PROJECT}.firebasestorage.app`;
const API = 'https://firebaserules.googleapis.com/v1';
const TARGETS = [
  { label: 'Firestore', file: 'firestore.rules', release: 'cloud.firestore' },
  { label: 'Storage', file: 'storage.rules', release: `firebase.storage/${BUCKET}` },
];

function token() {
  try {
    return execFileSync('gcloud', ['auth', 'print-access-token'], { encoding: 'utf8' }).trim();
  } catch (e) {
    console.error('Could not get a token from gcloud. In Cloud Shell run: gcloud auth login');
    process.exit(2);
  }
}

async function get(url, tok) {
  const res = await fetch(url, {
    headers: { Authorization: `Bearer ${tok}`, 'x-goog-user-project': PROJECT },
  });
  const body = await res.text();
  if (!res.ok) throw new Error(`${res.status} ${url}\n${body.slice(0, 400)}`);
  return JSON.parse(body);
}

const norm = (s) => s.replace(/\r\n/g, '\n').replace(/\s+$/, '') + '\n';

async function main() {
  const tok = token();
  let differs = false;
  for (const t of TARGETS) {
    const local = norm(fs.readFileSync(path.join(__dirname, '..', t.file), 'utf8'));
    const rel = await get(`${API}/projects/${PROJECT}/releases/${t.release}`, tok);
    const rs = await get(`${API}/${rel.rulesetName}`, tok);
    const files = (rs.source && rs.source.files) || [];
    const live = norm(files.map((f) => f.content).join('\n'));
    const when = rel.updateTime || rs.createTime || '?';
    if (live === local) {
      console.log(`✔ ${t.label}: live rules SAME as ${t.file} (live since ${when})`);
      continue;
    }
    differs = true;
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'rules-'));
    const liveFile = path.join(dir, `LIVE-${t.file}`);
    fs.writeFileSync(liveFile, live);
    console.log(`✘ ${t.label}: live rules DIFFER from ${t.file} (live since ${when})`);
    console.log(`  Live copy saved to ${liveFile}`);
    console.log('  Lines starting with - are only live; + are only in the repo:\n');
    spawnSync('diff', ['-u', '--label', `LIVE ${t.label}`, '--label', `REPO ${t.file}`, liveFile,
      path.join(__dirname, '..', t.file)], { stdio: 'inherit' });
    console.log('');
  }
  process.exit(differs ? 1 : 0);
}

main().catch((e) => { console.error('Check failed:', e.message); process.exit(2); });

// Hosting migration phase 0 — scripts/build-site.sh publishes an allowlist (what the browser
// loads), not the whole repo. Guards both directions:
//   - every same-origin file index.html, the service worker and the app's
//     scripts point at is in _site (otherwise the live app 404s on it);
//   - internal files (security rules, README, CLAUDE.md, docs, tests, scripts,
//     server code other than functions/dailyCore.js) are NOT in _site.
// _site is built from HEAD, so commit before trusting a local run.
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

const root = path.join(__dirname, '..');
const site = path.join(root, '_site');
const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });

execFileSync('bash', [path.join(root, 'scripts', 'build-site.sh')], { cwd: root, stdio: 'pipe' });
const has = rel => fs.existsSync(path.join(site, rel));
const read = rel => fs.readFileSync(path.join(root, rel), 'utf8');

// What the page and the worker load.
const html = read('index.html');
const sw = read('service-worker.js');
const local = s => s && !/^(https?:|data:|blob:|#|mailto:|javascript:)/.test(s) && !s.startsWith('//');
const clean = s => s.split(/[?#]/)[0].replace(/^\.\//, '');
const fromHtml = [...html.matchAll(/<(?:script|link|img)\b[^>]*\b(?:src|href)="([^"]+)"/g)].map(m => m[1]).filter(local).map(clean);
const core = [...(sw.match(/const CORE = \[([\s\S]*?)\];/) || ['', ''])[1].matchAll(/'\.\/([^']*)'/g)].map(m => m[1]);
const libs = [...(sw.match(/const LIB_FILES = \[([^\]]*)\]/) || ['', ''])[1].matchAll(/'\.\/([^']*)'/g)].map(m => m[1]);
const nf = [...(sw.match(/const NETWORK_FIRST_PATHS = \[([^\]]*)\]/) || ['', ''])[1].matchAll(/'([^']*)'/g)].map(m => m[1]);
// Paths the scripts name in quotes (templates, report images, vendor libraries…).
const appJs = ['script.js', 'bast.js', 'calendar.js', 'projects.js', 'tickets.js', 'weeklyreport.js', 'tables.js',
    'models3d.js', 'models3d-viewer.js', 'firebase-init.js', ...fs.readdirSync(path.join(root, 'js')).map(f => 'js/' + f)];
const quoted = appJs.flatMap(f => [...read(f).matchAll(/['"`]((?:vendor|templates|report-assets|icons|data|js|functions)\/[A-Za-z0-9_./-]+\.[a-z0-9]+)['"`]/g)].map(m => m[1]));
const need = [...new Set([...fromHtml, ...core, ...libs, ...nf, ...quoted].filter(p => p && !p.endsWith('/')))].sort();
t(`setiap file yang dimuat app ada di _site (${need.length} dicek)`, need.filter(p => !has(p)), []);
t('daftar CORE service worker terbaca', core.length > 20, true);

// What must stay out.
const banned = ['firestore.rules', 'storage.rules', 'README.md', 'CLAUDE.md', 'package.json', 'firebase.json',
    'storage-cors.json', '.firebaserc', '.github', '.claude', 'docs', 'tests', 'scripts',
    'functions/index.js', 'functions/backup.js', 'functions/housekeeping.js', 'functions/package.json', 'functions/README.md'];
t('file internal tidak ikut terbit', banned.filter(has), []);
const fnFiles = has('functions') ? fs.readdirSync(path.join(site, 'functions')) : [];
t('dari functions/ hanya dailyCore.js', fnFiles, ['dailyCore.js']);
const dots = []; (function walk(d) { for (const e of fs.readdirSync(d, { withFileTypes: true })) { if (e.name.startsWith('.')) dots.push(path.relative(site, path.join(d, e.name))); else if (e.isDirectory()) walk(path.join(d, e.name)); } })(site);
t('tidak ada dot-file di _site', dots, []);

let pass = 0;
T.forEach(x => { if (x.pass) pass++; console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}${x.pass ? '' : `\n        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`}`); });
console.log(`\n${pass}/${T.length} lulus`);
process.exit(pass === T.length ? 0 : 1);
